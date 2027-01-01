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

#[path = "p0_daemon_client_media/foreground.rs"]
mod foreground;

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
    PageRequestDirection, Pane, PaneKind, PaneNode, ThumbnailDerivationKind, ThumbnailIntent,
    ThumbnailKey, ThumbnailPixelTier, ThumbnailReply, ThumbnailRequest, ViewEditorIntent,
    ViewEditorPhase, ViewEditorSnapshot, ViewIntent, ViewPhase, ViewSnapshot, WorkMediaGroup,
    WorkRatingInput, WorkspaceIntent,
};
use weft_core::{
    file_http::MAX_HTTP_READERS,
    files::{CHUNK_SIZE, Manifest},
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE},
};

use trove_ffi::{UiTaskRef, UiWorkDisposition};

#[derive(Clone, Debug, serde::Deserialize)]
struct WorkspaceSnapshot {
    #[serde(flatten)]
    view: trove_ui::WorkspaceSnapshot,
    #[serde(default, rename = "pending_work")]
    _directives: Vec<UiTaskRef>,
}

impl std::ops::Deref for WorkspaceSnapshot {
    type Target = trove_ui::WorkspaceSnapshot;
    fn deref(&self) -> &Self::Target {
        &self.view
    }
}

fn json_u64(v: &serde_json::Value) -> Option<u64> {
    v.as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| v.as_u64())
}

fn persist_coordinator_workspace_json(coord: &TroveUiCoordinatorHandle) -> String {
    let ws: WorkspaceSnapshot = serde_json::from_str(
        &coord
            .workspace_snapshot_json()
            .expect("workspace_snapshot_json"),
    )
    .expect("decode coordinator WorkspaceSnapshot");
    serde_json::to_string(&ws.view).expect("encode persisted WorkspaceSnapshot")
}

async fn open_media_pane_in_coordinator(
    coord: &TroveUiCoordinatorHandle,
    binding: MediaPaneBinding,
) -> String {
    let _ = coord
        .reconcile_panes_json()
        .await
        .expect("reconcile initial panes");
    let ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    // Pick an independent single-pane view tab so DoubleClickMedia always spawns a fresh split media pane.
    let (target_tab_id, source_view_pane) = ws
        .tabs
        .iter()
        .find_map(|(tab_id, tab)| match &tab.root {
            PaneNode::Leaf(pane) if matches!(pane.kind, PaneKind::View(_)) => {
                Some((tab_id.clone(), pane.pane_id.clone()))
            }
            _ => None,
        })
        .expect("expected independent single-pane view tab");
    let _ = coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: target_tab_id,
                pane_id: source_view_pane,
                media: binding,
            })
            .unwrap(),
        )
        .await
        .expect("DoubleClickMedia");
    let summary: trove_ui::PaneReconcileSummary =
        serde_json::from_str(&coord.reconcile_panes_json().await.unwrap()).unwrap();
    summary
        .spawned_media_panes
        .into_iter()
        .next()
        .expect("expected spawned media pane")
}

async fn ack_coordinator_workspace_pending(coord: &TroveUiCoordinatorHandle) {
    let Ok(raw) = coord.workspace_pending_work_json() else {
        return;
    };
    let tasks: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap_or_default();
    for item in tasks {
        let Ok(task) = serde_json::from_value::<UiTaskRef>(item.clone()) else {
            continue;
        };
        if let Ok(work) = serde_json::from_value::<trove_ui::WorkspaceWork>(item["work"].clone())
            && let Some((kind, target)) = work.directive()
        {
            let reply = trove_ui::WorkspaceReply::DirectiveCompleted {
                kind,
                target: target.to_owned(),
                error: None,
            };
            let _ = coord
                .complete_workspace_work_json(task.clone(), serde_json::to_string(&reply).unwrap())
                .await;
            let _ = coord.acknowledge_workspace_work(task);
        }
    }
}

async fn ack_coordinator_thumbnails_drain(coord: &TroveUiCoordinatorHandle) {
    let Ok(raw) = coord.thumbnails_pending_work_json() else {
        return;
    };
    let tasks: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap_or_default();
    for item in tasks {
        let Ok(task) = serde_json::from_value::<UiTaskRef>(item.clone()) else {
            continue;
        };
        if let Ok(work) = serde_json::from_value::<trove_ui::ThumbnailWork>(item["work"].clone()) {
            let reply = match work {
                trove_ui::ThumbnailWork::ReleaseLease { lease_id, .. } => {
                    ThumbnailReply::LeaseReleased { lease_id }
                }
                trove_ui::ThumbnailWork::EvictCacheEntry { key } => {
                    ThumbnailReply::CacheEvicted { key }
                }
                trove_ui::ThumbnailWork::DecodeThumbnail { .. } => continue,
            };
            let _ = coord
                .complete_thumbnail_work_json(task.clone(), serde_json::to_string(&reply).unwrap())
                .await;
            let _ = coord.acknowledge_thumbnail_work(task);
        }
    }
}

async fn ack_coordinator_media_pending(coord: &TroveUiCoordinatorHandle, pane_id: &str) {
    let Ok(raw) = coord.media_stage_pending_work_json(pane_id.to_owned()) else {
        return;
    };
    let tasks: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap_or_default();
    for item in tasks {
        let Ok(task) = serde_json::from_value::<UiTaskRef>(item.clone()) else {
            continue;
        };
        let kind = item["work"]["kind"].as_str().unwrap_or("");
        let reply = match kind {
            "drain_reads" => Some(MediaStageReply::ReadsDrained { error: None }),
            "stop_audio" => Some(MediaStageReply::AudioStopped { error: None }),
            "release_surfaces" => Some(MediaStageReply::SurfacesReleased { error: None }),
            "retire_native_media" => {
                let generation = json_u64(&item["work"]["generation"]).unwrap_or(0);
                Some(MediaStageReply::NativeMediaRetired {
                    generation,
                    error: None,
                })
            }
            "await_backend_close" | "close_backend" => Some(MediaStageReply::BackendClosed {
                acknowledged: true,
                error: None,
            }),
            "close_rust_reader" => Some(MediaStageReply::RustReaderClosed { error: None }),
            _ => None,
        };
        if let Some(reply) = reply {
            let _ = coord
                .complete_media_stage_work_json(
                    pane_id.to_owned(),
                    task.clone(),
                    serde_json::to_string(&reply).unwrap(),
                )
                .await;
            let _ = coord.acknowledge_media_stage_work(pane_id.to_owned(), task);
        }
    }
}

async fn close_coordinator_with_acks(coord: &TroveUiCoordinatorHandle) -> UiCloseReport {
    let media_panes: Vec<String> = coord
        .snapshot_json()
        .ok()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|v| {
            v["active_media_pane_ids"].as_array().map(|arr| {
                arr.iter()
                    .filter_map(|p| p.as_str().map(str::to_owned))
                    .collect()
            })
        })
        .unwrap_or_default();
    let close = coord.close();
    tokio::pin!(close);
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    loop {
        tokio::select! {
            report = &mut close => return report,
            _ = tick.tick() => {
                ack_coordinator_workspace_pending(coord).await;
                ack_coordinator_thumbnails_drain(coord).await;
                for pane in &media_panes {
                    ack_coordinator_media_pending(coord, pane).await;
                }
            }
        }
    }
}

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
    let filter =
        format!("testsrc2=size=160x120:rate=30:duration=2,noise=alls={noise_strength}:allf=t");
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
    assert!(
        timescale > 0 && duration > 0,
        "mvhd must have positive duration"
    );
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
        assert!(
            sample_count >= 30,
            "expected >= 30 video samples, got {sample_count}"
        );
        let first_sample_size = if uniform_size > 0 {
            uniform_size
        } else {
            u32::from_be_bytes(stsz[12..16].try_into().unwrap())
        };
        assert!(
            first_sample_size > 0,
            "first H.264 sample must be non-empty"
        );

        let first_sample_offset = if let Some((_, s, e)) =
            stbl_boxes.iter().find(|(t, _, _)| t == b"stco").copied()
        {
            let stco = &stbl[s..e];
            assert!(u32::from_be_bytes(stco[4..8].try_into().unwrap()) > 0);
            u32::from_be_bytes(stco[8..12].try_into().unwrap()) as u64
        } else if let Some((_, s, e)) = stbl_boxes.iter().find(|(t, _, _)| t == b"co64").copied() {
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

async fn drive_coord_media_pane_close_with_acks(coord: &TroveUiCoordinatorHandle, pane_id: &str) {
    let mut states = coord
        .media_stage_states_json(pane_id.to_owned())
        .expect("media_stage_states_json");
    coord
        .dispatch_media_stage_json(
            pane_id.to_owned(),
            serde_json::to_string(&MediaStageIntent::Close).unwrap(),
        )
        .await
        .expect("dispatch MediaStageIntent::Close");

    let mut wait_and_ack = async |kind: &str, phase: &str, reply: MediaStageReply| {
        let (_, snap): (_, serde_json::Value) =
            wait_json_stream(&mut states, |v: &serde_json::Value| {
                v["close_phase"]["phase"] == phase
                    && v["pending_work"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|w| w["work"]["kind"] == kind))
            })
            .await;
        let task_val = snap["pending_work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["work"]["kind"] == kind)
            .unwrap();
        let task: UiTaskRef = serde_json::from_value(task_val.clone()).unwrap();
        let res_json = coord
            .complete_media_stage_work_two_phase_json(
                pane_id.to_owned(),
                task.clone(),
                serde_json::to_string(&reply).unwrap(),
            )
            .await
            .expect("complete close stage work");
        let decision: UiDispatchDecision = serde_json::from_str(&res_json).unwrap();
        assert_eq!(decision.admission, "applied");
        assert!(
            coord
                .acknowledge_media_stage_work(pane_id.to_owned(), task)
                .unwrap()
        );
    };
    wait_and_ack(
        "stop_audio",
        "stopping_audio",
        MediaStageReply::AudioStopped { error: None },
    )
    .await;
    wait_and_ack(
        "release_surfaces",
        "releasing_surfaces",
        MediaStageReply::SurfacesReleased { error: None },
    )
    .await;
    wait_and_ack(
        "await_backend_close",
        "awaiting_backend_ack",
        MediaStageReply::BackendClosed {
            acknowledged: true,
            error: None,
        },
    )
    .await;
    let _ = wait_json_stream(&mut states, |v: &serde_json::Value| {
        v["close_phase"]["phase"] == "closed"
    })
    .await;
    assert!(
        coord.active_media_for_pane(pane_id.to_owned()).is_none(),
        "CloseRustReader must close and release active_media handle"
    );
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
    let mut last_json = String::new();
    match tokio::time::timeout(DEADLINE, async {
        while let Some(item) = stream.next().await {
            let env = item.expect("ui state stream error");
            last_json = env.json.clone();
            let parsed: T = serde_json::from_str(&env.json).expect("valid snapshot JSON");
            if predicate(&parsed) {
                return (env, parsed);
            }
        }
        panic!("ui state stream ended before predicate matched; last={last_json}");
    })
    .await
    {
        Ok(found) => found,
        Err(err) => panic!("timed out waiting for expected UI snapshot ({err}); last={last_json}"),
    }
}

async fn wait_json_stream<T: serde::de::DeserializeOwned>(
    stream: &mut rust_runtime::BoxStream<'static, Result<String, UiFfiError>>,
    mut predicate: impl FnMut(&T) -> bool,
) -> (String, T) {
    let mut last_json = String::new();
    match tokio::time::timeout(DEADLINE, async {
        while let Some(item) = stream.next().await {
            let json = item.expect("ui json state stream error");
            last_json = json.clone();
            let payload = match serde_json::from_str::<trove_ffi::UiSnapshotEnvelope>(&json) {
                Ok(envelope) => envelope.json,
                Err(_) => json.clone(),
            };
            let parsed: T = match serde_json::from_str(&payload) {
                Ok(parsed) => parsed,
                Err(_) => {
                    let mut val: serde_json::Value =
                        serde_json::from_str(&payload).expect("valid snapshot JSON");
                    if let Some(obj) = val.as_object_mut() {
                        obj.remove("pending_work");
                    }
                    serde_json::from_value(val).expect("valid snapshot JSON")
                }
            };
            if predicate(&parsed) {
                return (payload, parsed);
            }
        }
        panic!("ui json state stream ended before predicate matched; last={last_json}");
    })
    .await
    {
        Ok(found) => found,
        Err(err) => {
            panic!("timed out waiting for expected JSON snapshot ({err}); last={last_json}")
        }
    }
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
    (
        res.created_items["w"].clone(),
        res.created_items["f"].clone(),
    )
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
    let platform_sock = endpoints
        .platform
        .to_str()
        .expect("utf8 platform_sock")
        .to_owned();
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
    let other_manifest =
        import_blob(&host, &staging_dir, "other-secret.png", &other_ws_bytes).await;

    let owner = host.files().owner();
    let ws_p0_lib = Library::local(owner.clone(), WS_P0);
    ws_p0_lib
        .catalog()
        .initialize()
        .await
        .expect("catalog init");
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
        root_view
            .entries
            .iter()
            .all(|e| e.kind == LibraryItemKind::Folder),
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

    // 6b. Coordinator View pane (`recent_imports`): lists works across BOTH `photos/` and `videos/`,
    //     and inline search returns hits across both directories.
    let coord = ui_app
        .open_coordinator(None, None)
        .await
        .expect("open_coordinator");
    let _ = coord.reconcile_panes_json().await.expect("reconcile init");
    let initial_ws_snap: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let initial_tab_id = initial_ws_snap.active_tab_id.clone();
    let PaneNode::Leaf(Pane {
        pane_id: initial_view_pane,
        ..
    }) = &initial_ws_snap.tabs[&initial_tab_id].root
    else {
        panic!("expected initial single-pane independent tab");
    };
    let initial_view_pane = initial_view_pane.clone();

    let mut view_states = coord
        .view_states_json(initial_view_pane.clone())
        .expect("view_states_json");
    coord
        .dispatch_view_json(
            initial_view_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("request initial page");
    let (_, recent_snap): (_, ViewSnapshot) =
        wait_json_stream(&mut view_states, |v: &ViewSnapshot| {
            v.phase == ViewPhase::Ready
        })
        .await;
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

    // Inline search across directories via coordinator view pane.
    coord
        .dispatch_view_json(
            initial_view_pane.clone(),
            serde_json::to_string(&ViewIntent::EnterSearch).unwrap(),
        )
        .await
        .expect("EnterSearch");
    coord
        .dispatch_view_json(
            initial_view_pane.clone(),
            serde_json::to_string(&ViewIntent::UpdateSearchText {
                text: "Aurora".into(),
            })
            .unwrap(),
        )
        .await
        .expect("UpdateSearchText");
    let (_, search_snap): (_, ViewSnapshot) =
        wait_json_stream(&mut view_states, |v: &ViewSnapshot| {
            v.search.is_active
                && v.search.query_text == "Aurora"
                && v.phase == ViewPhase::Ready
                && v.rows.len() >= 2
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
    drop(view_states);

    // 6c. Coordinator Inspector pane: inspect `mp4_work_id` across directories.
    let mut insp_states = coord
        .inspector_states_json(initial_view_pane.clone())
        .expect("inspector_states_json");
    coord
        .dispatch_inspector_json(
            initial_view_pane.clone(),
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
    let (_, insp_snap) = wait_json_stream(&mut insp_states, |s: &InspectorSnapshot| {
        s.phase == InspectorPhase::Ready
    })
    .await;
    let detail = insp_snap.detail.as_ref().expect("inspector detail");
    assert_eq!(detail.title, "Aurora Ocean Video");
    assert_eq!(detail.members.len(), 1);
    assert_eq!(detail.members[0].file_id, mp4_file_id);
    assert!(insp_snap.can_rate);
    drop(insp_states);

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
    drop(editor_states);
    editor.close().await;

    // 6e. Coordinator Connection: verify live route & capabilities over daemon UDS.
    let mut conn_states = coord.connection_states_json();
    coord
        .dispatch_connection_json(serde_json::to_string(&ConnectionIntent::Connect).unwrap())
        .await
        .expect("ConnectionIntent::Connect");
    let (_, conn_snap) = wait_json_stream(&mut conn_states, |s: &ConnectionSnapshot| {
        s.phase == ConnectionPhase::Connected
    })
    .await;
    assert!(conn_snap.capabilities.local_library);
    assert!(conn_snap.capabilities.local_management);
    assert!(conn_snap.capabilities.search_ready);
    drop(conn_states);

    // 6f. `TroveUiPortableManagement`: attach over real `management.sock` Connect RPC and load routes & jobs.
    let management = ui_app
        .open_portable_management_unix(management_sock.clone(), WS_P0.into())
        .expect("open_portable_management_unix");
    assert_eq!(management.transport_kind(), "unix_uds");
    let mut mgmt_states = management.states_json();
    management
        .dispatch_routes_json(serde_json::to_string(&trove_ui::RouteOpsIntent::LoadRoutes).unwrap())
        .await
        .expect("RouteOpsIntent::LoadRoutes");
    management
        .dispatch_activity_json(
            serde_json::to_string(&trove_ui::ActivityIntent::LoadJobs {
                status_filter: None,
                provider_filter: None,
                origin_filter: None,
                reset: true,
            })
            .unwrap(),
        )
        .await
        .expect("ActivityIntent::LoadJobs");
    let (_, mgmt_val) = wait_json_stream(&mut mgmt_states, |v: &serde_json::Value| {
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

    // 6h. Coordinator MediaStage (P1 #6):
    //     - Nonexistent file target MUST fail with real `MediaOpenFailed` (NEVER fabricated `Opened`!)
    //     - Real sequence opens genuine `active_media_for_pane()`, supports real `Seek`, rejects stale
    //       frames, and strictly gates close phases on host acknowledgements!
    let bad_target = MediaOpenTarget {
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
    };
    let bad_pane =
        open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&bad_target)).await;
    let mut bad_states = coord
        .media_stage_states_json(bad_pane.clone())
        .expect("bad stage states");
    coord
        .dispatch_media_stage_json(
            bad_pane.clone(),
            serde_json::to_string(&MediaStageIntent::OpenTarget { target: bad_target }).unwrap(),
        )
        .await
        .expect("dispatch OpenTarget nonexistent");
    let (_, bad_snap): (_, serde_json::Value) =
        wait_json_stream(&mut bad_states, |v: &serde_json::Value| {
            v["playback_state"]["state"] == "error"
        })
        .await;
    assert_eq!(bad_snap["playback_state"]["error"]["kind"], "not_found");
    assert!(
        coord.active_media_for_pane(bad_pane.clone()).is_none(),
        "failed OpenMedia must NOT hold an active_media handle"
    );
    drop(bad_states);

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
    let media_pane =
        open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&png_open_target)).await;
    let stage_obs = coord
        .observe_media_stage(media_pane.clone())
        .expect("observe_media_stage");
    let mut stage_facts = stage_obs.facts().expect("stage facts");
    let mut stage_states = coord
        .media_stage_states_json(media_pane.clone())
        .expect("stage states");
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
    coord
        .dispatch_media_stage_json(
            media_pane.clone(),
            serde_json::to_string(&MediaStageIntent::OpenSequence {
                sequence: seq,
                group_index: 0,
                member_index: 0,
            })
            .unwrap(),
        )
        .await
        .expect("OpenSequence");
    let (_, opened_val): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            json_u64(&v["active_media_generation"]).is_some_and(|g| g >= 1)
        })
        .await;
    let gen1 = json_u64(&opened_val["active_media_generation"]).unwrap();

    coord
        .dispatch_media_stage_json(
            media_pane.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextWork {
                expected_open_id: opened_val["open_id"].as_str().unwrap().to_owned(),
            })
            .unwrap(),
        )
        .await
        .expect("NavigateNextWork");
    let stage_snap: serde_json::Value =
        serde_json::from_str(&coord.media_stage_snapshot_json(media_pane.clone()).unwrap())
            .unwrap();
    let gen2 = json_u64(&stage_snap["media_generation"]).unwrap();
    assert!(gen2 > gen1);
    assert_eq!(stage_snap["current_target"]["file_id"], mp4_file_id);
    let retire_item = stage_snap["pending_work"]
        .as_array()
        .and_then(|arr| {
            arr.iter().find(|w| {
                w["work"]["kind"] == "retire_native_media"
                    && json_u64(&w["work"]["generation"]) == Some(gen1)
            })
        })
        .expect("switching active media MUST emit RetireNativeMedia for previous generation");
    let retire_task: UiTaskRef = serde_json::from_value(retire_item.clone()).unwrap();
    coord
        .complete_media_stage_work_json(
            media_pane.clone(),
            retire_task.clone(),
            serde_json::to_string(&MediaStageReply::NativeMediaRetired {
                generation: gen1,
                error: None,
            })
            .unwrap(),
        )
        .await
        .expect("complete RetireNativeMedia");
    assert!(
        !coord
            .acknowledge_media_stage_work(media_pane.clone(), retire_task)
            .unwrap()
    );
    let _ = wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
        json_u64(&v["media_generation"]) == Some(gen2)
            && json_u64(&v["active_media_generation"]) == Some(gen2)
    })
    .await;
    let stage_media = coord
        .active_media_for_pane(media_pane.clone())
        .expect("coordinator media pane must expose real opened TroveLibraryMedia");
    assert_eq!(stage_media.info().file.hash, mp4_manifest.hash);
    coord
        .dispatch_media_stage_json(
            media_pane.clone(),
            serde_json::to_string(&MediaStageIntent::Seek { target_ms: 1_000 }).unwrap(),
        )
        .await
        .expect("MediaStageIntent::Seek");
    let (_, seeked_snap): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            json_u64(&v["position_ms"]) == Some(1_000)
        })
        .await;
    assert_eq!(json_u64(&seeked_snap["position_ms"]), Some(1_000));
    assert_eq!(
        stage_media.media().snapshot().desired.seek_us,
        Some(1_000_000),
        "MediaStage Seek must drive real TroveMediaSession Seek"
    );

    // Stale frame observation from gen1 must be rejected!
    coord
        .dispatch_media_stage_json(
            media_pane.clone(),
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
    drop(stage_media);
    drop(stage_states);
    drop(stage_facts);

    // 6i. Coordinator Thumbnails: schedule visible + prefetch, complete visible, apply pressure.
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
    coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::SetActivePlayers { active_players: 2 })
                .unwrap(),
        )
        .await
        .expect("SetActivePlayers");
    coord
        .dispatch_thumbnails_json(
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
    let thumb_pending: Vec<serde_json::Value> =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let visible_item = thumb_pending
        .iter()
        .find(|w| w["work"]["kind"] == "decode_thumbnail" && w["work"]["priority"] == "visible")
        .expect("expected visible decode_thumbnail pending work");
    let visible_task: UiTaskRef = serde_json::from_value(visible_item.clone()).unwrap();
    coord
        .complete_thumbnail_work_json(
            visible_task.clone(),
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
        .expect("complete_thumbnail_work_json");
    assert!(!coord.acknowledge_thumbnail_work(visible_task).unwrap());
    let thumb_snap: serde_json::Value =
        serde_json::from_str(&coord.thumbnails_snapshot_json().unwrap()).unwrap();
    let ready_leases: Vec<OutputLease> =
        serde_json::from_value(thumb_snap["ready_leases"].clone()).unwrap();
    assert!(
        ready_leases
            .iter()
            .any(|lease| lease.key == thumb_key && lease.lease_id == "lease-png-1"),
        "ready_leases must contain lease-png-1 for thumb_key: {ready_leases:?}"
    );
    assert_eq!(json_u64(&thumb_snap["active_players"]), Some(2));
    coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::ApplyBudgetPressure).unwrap(),
        )
        .await
        .expect("ApplyBudgetPressure");
    let pressure_snap: serde_json::Value =
        serde_json::from_str(&coord.thumbnails_snapshot_json().unwrap()).unwrap();
    assert_eq!(json_u64(&pressure_snap["in_flight_prefetch"]), Some(0));
    assert_eq!(json_u64(&pressure_snap["active_players"]), Some(2));

    // 6j. Coordinator ActionCenter: Rate Work 4 stars (80) -> Clear -> Undo (restores 80)!
    let mut act_states = coord.action_center_states_json();
    let initial_version = ws_p0_lib.state().await.unwrap().applied_version;
    let cmd_rate = uuid::Uuid::now_v7().to_string();
    coord
        .dispatch_action_json(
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
    let (_, after_rate) = wait_json_stream(&mut act_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_rate)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let rated_item = ws_p0_lib.get(mp4_work_id.clone()).await.unwrap();
    assert_eq!(
        rated_item
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(80)
    );
    let version_after_rate = match &after_rate.commands[&cmd_rate].status {
        CommandStatus::Succeeded { receipt } => receipt.confirmed_version.clone(),
        other => panic!("unexpected status: {other:?}"),
    };

    let cmd_clear = uuid::Uuid::now_v7().to_string();
    coord
        .dispatch_action_json(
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
    let (_, after_clear) = wait_json_stream(&mut act_states, |s: &ActionCenterSnapshot| {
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

    let undo_token = after_clear
        .latest_undo
        .clone()
        .expect("UndoToken after Clear");
    let cmd_undo = uuid::Uuid::now_v7().to_string();
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::DispatchUndo {
                new_command_id: cmd_undo.clone(),
                undo_token,
            })
            .unwrap(),
        )
        .await
        .expect("DispatchUndo");
    let _ = wait_json_stream(&mut act_states, |s: &ActionCenterSnapshot| {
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
    drop(act_states);

    // 6k. Coordinator Workspace: verify layout math (`1000 -> 350/650`, `840 -> 300/540`)
    //     and dual-playback audio ownership (`work.mute_audio_pane` BEFORE `work.apply_audio_state`).
    let ws_obs = coord.observe_workspace().expect("observe_workspace");
    let mut ws_facts = ws_obs.facts().expect("ws facts");

    // Double-click video -> spawns View + Media split tab (35% / 65%).
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: initial_tab_id.clone(),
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
    let split_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let split_tab = &split_ws.tabs[&split_ws.active_tab_id];
    let mut view_pane_id = String::new();
    let mut media_pane_1 = String::new();
    split_tab.root.for_each_pane(&mut |pane| match &pane.kind {
        PaneKind::View(_) => view_pane_id = pane.pane_id.clone(),
        PaneKind::Media(_) => media_pane_1 = pane.pane_id.clone(),
    });

    // Layout math: 1000 -> 350/650, 840 -> 300/540!
    let layout_1000: ComputedLayout = serde_json::from_str(
        &coord
            .compute_layout_json(1000.0, 600.0, None)
            .expect("compute_layout_json 1000"),
    )
    .unwrap();
    assert!((layout_1000.panes[&view_pane_id].frame.width - 350.0).abs() < 0.01);
    assert!((layout_1000.panes[&media_pane_1].frame.width - 650.0).abs() < 0.01);

    let layout_840: ComputedLayout = serde_json::from_str(
        &coord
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
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::SetPlayerPinned {
                tab_id: split_tab_1.clone(),
                pane_id: media_pane_1.clone(),
                pinned: true,
            })
            .unwrap(),
        )
        .await
        .expect("pin player 1");
    coord
        .dispatch_workspace_json(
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
    let split2_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let split_tab_2 = split2_ws.active_tab_id.clone();
    let mut media_pane_2 = String::new();
    split2_ws.tabs[&split_tab_2]
        .root
        .for_each_pane(&mut |pane| {
            if matches!(pane.kind, PaneKind::Media(_)) {
                media_pane_2 = pane.pane_id.clone();
            }
        });

    assert_ne!(split_tab_1, split_tab_2);
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: split_tab_1.clone(),
                pane_id: media_pane_1.clone(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<WorkspaceSnapshot>(&coord.workspace_snapshot_json().unwrap())
            .unwrap()
            .active_audio_pane_id,
        split2_ws.active_audio_pane_id,
    );
    for intent in [
        WorkspaceIntent::SplitPaneAtEdge {
            source_tab_id: split_tab_2.clone(),
            source_pane_id: media_pane_2.clone(),
            target_tab_id: split_tab_1.clone(),
            target_pane_id: media_pane_1.clone(),
            edge: trove_ui::DropEdge::Bottom,
        },
        WorkspaceIntent::SelectTab {
            tab_id: split_tab_1.clone(),
        },
    ] {
        coord
            .dispatch_workspace_json(serde_json::to_string(&intent).unwrap())
            .await
            .unwrap();
    }
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: split_tab_1.clone(),
                pane_id: media_pane_1.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("ActivateAudioPane 1");
    assert_eq!(
        serde_json::from_str::<WorkspaceSnapshot>(&coord.workspace_snapshot_json().unwrap())
            .unwrap()
            .active_audio_pane_id
            .as_deref(),
        Some(media_pane_1.as_str()),
    );
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::ActivateAudioPane {
                tab_id: split_tab_1.clone(),
                pane_id: media_pane_2.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("ActivateAudioPane 2");
    let switch_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    assert_eq!(
        switch_ws.active_audio_pane_id.as_deref(),
        Some(media_pane_2.as_str())
    );

    // Verify ordered audio events on `ws_facts`: MuteAudioPane(pane1) BEFORE ApplyAudioState(pane2)!
    let mut saw_mute_1 = false;
    let mut saw_apply_2_after_mute_1 = false;
    tokio::time::timeout(DEADLINE, async {
        while let Some(ev) = ws_facts.next().await {
            let ev = ev.unwrap();
            if ev.kind == "work.mute_audio_pane" {
                let v: serde_json::Value = serde_json::from_str(&ev.json).unwrap();
                if v["work"]["pane_id"] == media_pane_1 {
                    saw_mute_1 = true;
                }
            } else if ev.kind == "work.apply_audio_state" {
                let v: serde_json::Value = serde_json::from_str(&ev.json).unwrap();
                if v["work"]["pane_id"] == media_pane_2 && v["work"]["effective_muted"] == false {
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
    drop(ws_facts);

    // Verify workspace persistence & restart recovery (forces all players paused) and clean close drain!
    let persisted_ws_json = persist_coordinator_workspace_json(&coord);
    let coord_close = close_coordinator_with_acks(&coord).await;
    assert!(coord_close.clean, "{coord_close:?}");

    let recovered_coord = ui_app
        .open_coordinator(Some(persisted_ws_json), None)
        .await
        .expect("open_coordinator persisted");
    let recovered_snap: WorkspaceSnapshot =
        serde_json::from_str(&recovered_coord.workspace_snapshot_json().unwrap()).unwrap();
    assert_eq!(recovered_snap.active_audio_pane_id, None);
    let recovered_close = close_coordinator_with_acks(&recovered_coord).await;
    assert!(recovered_close.clean, "{recovered_close:?}");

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
    assert_eq!(
        ui_close_1, ui_close_2,
        "TroveUiApp::close must be idempotent"
    );

    let lib_close = daemon_lib.close().await;
    assert_eq!(
        lib_close.first_error, None,
        "clean daemon client close must have no first_error: {lib_close:?}"
    );
    assert!(
        lib_close.media_drained,
        "all media sessions must drain cleanly"
    );
    assert!(
        lib_close.cache_closed,
        "app-private cache must close cleanly"
    );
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
    let warm_deleted_err = read_media_slice(&live_mp4, 0, 64).await.expect_err(
        "reading ALREADY-WARM-CACHED chunk 0 after Item deletion MUST fail immediately",
    );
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
    assert!(
        matches!(warm_revoked_err, MediaError::Io | MediaError::Cancelled),
        "expected MediaError::Io or MediaError::Cancelled on warm cached read after grant revocation, got: {warm_revoked_err:?}"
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
    assert!(
        matches!(
            reopen_revoked_err,
            LibraryError::PermissionDenied | LibraryError::Closed
        ),
        "expected PermissionDenied or Closed when reopening warm-cached file with revoked grant, got: {reopen_revoked_err:?}"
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
    remote_lib
        .catalog()
        .initialize()
        .await
        .expect("remote catalog init");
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
    let lan =
        weft_core::lan::LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), &bearer_token)
            .expect("LanConfig");
    let lan = remote_host
        .files()
        .with_lan_files(lan, "trove", WS_P0)
        .expect("attach LAN file store");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS listener");
    let remote_addr = listener.local_addr().expect("remote local_addr");
    let remote_url = format!("https://127.0.0.1:{}", remote_addr.port());
    let lan_stop = weft_core::CancellationToken::new();
    let lan_stop_task = lan_stop.clone();
    let lan_owner = remote_owner.clone();
    let lan_authorize: weft_core::rpc::ItemSpaceAuthorizer = Arc::new(|_ctx, space| {
        if space.app_id == "trove" && space.workspace_id == WS_P0 {
            Ok(())
        } else {
            Err(weft_core::ConnectError::permission_denied(
                "unauthorized workspace",
            ))
        }
    });
    let lan_task = tokio::spawn(async move {
        let _ =
            weft_core::lan::serve_lan(listener, lan_owner, lan_authorize, lan_stop_task, lan).await;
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
    direct_lib
        .catalog()
        .initialize()
        .await
        .expect("catalog init");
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
    //    `list_views_json()`, coordinator `"similar"` pane, and `open_view_editor(Some("similar"))`.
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
    assert_eq!(
        seed_list_1, seed_list_2,
        "similar seed must not churn across list_views_json"
    );

    let coord = ui_app
        .open_coordinator(None, Some(ws_store_path.to_str().unwrap().into()))
        .await
        .expect("open_coordinator with store");
    let _ = coord.reconcile_panes_json().await.expect("reconcile init");
    // Single-root ownership: opening a second coordinator for the same workspace MUST fail!
    assert!(
        ui_app.open_coordinator(None, None).await.is_err(),
        "second concurrent open_coordinator on same workspace must be rejected"
    );

    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::AddViewTab {
                tab_id: "tab-sim".into(),
                view_id: "similar".into(),
                title: "Similar".into(),
                layout: None,
                select: true,
            })
            .unwrap(),
        )
        .await
        .expect("AddViewTab similar");
    let sim_pane = serde_json::from_str::<trove_ui::PaneReconcileSummary>(
        &coord.reconcile_panes_json().await.unwrap(),
    )
    .unwrap()
    .spawned_view_panes
    .into_iter()
    .next()
    .expect("spawned similar pane");
    let mut sim_view_states = coord
        .view_states_json(sim_pane.clone())
        .expect("sim_view_states");
    coord
        .dispatch_view_json(
            sim_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("request similar page");
    let (_, sim_view_snap): (_, ViewSnapshot) =
        wait_json_stream(&mut sim_view_states, |v: &ViewSnapshot| {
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
    {
        use trove_ffi::UiDiagnostics;
        assert_eq!(sim_editor.drain_diagnostics(), UiDiagnostics::default());
        sim_editor.set_metrics_enabled(true);
        sim_editor.set_metrics_enabled(false);
    }
    sim_editor.close().await;

    // 2. P1 #10: Workspace switching MUST verify the actual connected library and reject mismatch;
    //    `open_portable_management_unix` MUST reject mismatched workspace_id!
    let mut conn_states = coord.connection_states_json();
    coord
        .dispatch_connection_json(
            serde_json::to_string(&ConnectionIntent::SwitchWorkspace {
                node_id: "mac-node-hardening".into(),
                workspace_id: WS_OTHER.into(),
            })
            .unwrap(),
        )
        .await
        .expect("SwitchWorkspace mismatch");
    let (_, rejected_conn): (_, ConnectionSnapshot) =
        wait_json_stream(&mut conn_states, |s: &ConnectionSnapshot| {
            s.phase == ConnectionPhase::Unauthorized && s.last_error.is_some()
        })
        .await;
    assert_eq!(rejected_conn.phase, ConnectionPhase::Unauthorized);
    assert!(rejected_conn.last_error.is_some());
    drop(conn_states);

    let mgmt_mismatch =
        ui_app.open_portable_management_unix(management_sock.clone(), WS_OTHER.into());
    assert!(
        matches!(mgmt_mismatch, Err(UiFfiError::PermissionDenied { .. })),
        "open_portable_management_unix with mismatched workspace_id must return PermissionDenied"
    );

    // 3. P1 #11: Coordinator Thumbnails retains unacknowledged decode AND release directives in
    //    `thumbnails_pending_work_json()` so late subscribers recover 100% of work!
    let key1 = ThumbnailKey {
        file_hash: "1".repeat(64),
        derivation_kind: ThumbnailDerivationKind::ImagePreview,
        pixel_tier: ThumbnailPixelTier::Medium,
    };
    coord
        .dispatch_thumbnails_json(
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
    let pending_decode: serde_json::Value = serde_json::from_str(
        &coord
            .thumbnails_pending_work_json()
            .expect("pending_work_json"),
    )
    .unwrap();
    let decode_item = pending_decode
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "decode_thumbnail")
        .expect("DecodeThumbnail must be recoverable from pending_work");
    let decode_task: UiTaskRef = serde_json::from_value(decode_item.clone()).unwrap();

    coord
        .complete_thumbnail_work_json(
            decode_task.clone(),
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
    assert!(!coord.acknowledge_thumbnail_work(decode_task).unwrap());
    let after_decode_pending: serde_json::Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    assert!(
        after_decode_pending.as_array().unwrap().is_empty(),
        "settled DecodeThumbnail must be cleared from pending_work"
    );

    // Trigger lease release by switching viewport to empty -> ReleaseLease MUST remain pending
    // until host explicitly settles it via `complete_thumbnail_work_json` + acknowledge!
    coord
        .dispatch_thumbnails_json(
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
    coord
        .dispatch_thumbnails_json(
            serde_json::to_string(&ThumbnailIntent::ApplyBudgetPressure).unwrap(),
        )
        .await
        .expect("ApplyBudgetPressure to trigger ReleaseLease");
    let pending_release: serde_json::Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    let release_item = pending_release
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["work"]["kind"] == "release_lease")
        .expect("ReleaseLease MUST NOT be auto-acknowledged; must stay in pending_work");
    let release_task: UiTaskRef = serde_json::from_value(release_item.clone()).unwrap();
    let release_task_id = release_task.task_id;
    coord
        .complete_thumbnail_work_json(
            release_task.clone(),
            serde_json::to_string(&ThumbnailReply::LeaseReleased {
                lease_id: "lease-late-1".into(),
            })
            .unwrap(),
        )
        .await
        .expect("complete ReleaseLease");
    assert!(coord.acknowledge_thumbnail_work(release_task).unwrap());
    let final_pending: serde_json::Value =
        serde_json::from_str(&coord.thumbnails_pending_work_json().unwrap()).unwrap();
    assert!(
        !final_pending
            .as_array()
            .unwrap()
            .iter()
            .any(|w| json_u64(&w["task_id"]) == Some(release_task_id)),
        "settled ReleaseLease must be cleared from pending_work"
    );

    // 4. P1 #7: Coordinator durable on-disk workspace persistence + real child pane drain
    //    on tab close & coordinator close + error surfacing on unwritable path!
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::CloseTab {
                tab_id: "tab-sim".into(),
            })
            .unwrap(),
        )
        .await
        .expect("CloseTab");
    let retire_summary: trove_ui::PaneReconcileSummary =
        serde_json::from_str(&coord.reconcile_panes_json().await.unwrap()).unwrap();
    assert!(
        retire_summary.retired_view_panes.contains(&sim_pane),
        "closing tab + reconcile must retire spawned view pane"
    );
    assert!(
        coord.view_snapshot_json(sim_pane.clone()).is_err(),
        "retired view pane must be closed and inaccessible"
    );
    let coord_close = close_coordinator_with_acks(&coord).await;
    assert!(
        coord_close.clean,
        "coordinator close must be clean: {coord_close:?}"
    );
    assert!(
        ws_store_path.exists(),
        "workspace store file MUST be durably persisted to disk"
    );
    // Reopen coordinator from disk with `persisted_json: None` and confirm valid reload!
    let coord_reloaded = ui_app
        .open_coordinator(None, Some(ws_store_path.to_str().unwrap().into()))
        .await
        .expect("reload coordinator from durable store_path");
    assert!(coord_reloaded.workspace_snapshot_json().is_ok());
    assert!(close_coordinator_with_acks(&coord_reloaded).await.clean);

    // Unwritable workspace store path (replaced with a directory before close!) MUST surface error!
    let bad_ws_path = dir.path().join("workspace-persist-fail.json");
    let bad_ws_app = TroveUiApp::from_library(daemon_lib.clone(), "mac-node-ws-fail".into(), None)
        .expect("TroveUiApp for ws persist fail test");
    let bad_coord = bad_ws_app
        .open_coordinator(None, Some(bad_ws_path.to_str().unwrap().into()))
        .await
        .expect("open coordinator before path becomes unwritable");
    std::fs::create_dir(&bad_ws_path).expect("replace target path with directory");
    let bad_coord_close = close_coordinator_with_acks(&bad_coord).await;
    assert!(
        !bad_coord_close.clean && !bad_coord_close.errors.is_empty(),
        "unwritable workspace store MUST report non-clean close: {bad_coord_close:?}"
    );
    let _ = bad_ws_app.close().await;

    // 5. P1 #8 & #9: Concurrent child creation racing `TroveUiApp::close()`, AND dropping the
    //    first `close()` future immediately after starting while a second `close()` awaits drain!
    let race_app = TroveUiApp::from_library(daemon_lib.clone(), "mac-node-race".into(), None)
        .expect("TroveUiApp for close race");
    let pre_coord = race_app
        .open_coordinator(None, None)
        .await
        .expect("pre-close coordinator");
    let pre_editor = race_app
        .open_view_editor(Some("recent_imports".into()), false)
        .await
        .expect("pre-close view editor");
    {
        let mut first_close = Box::pin(race_app.close());
        let _ = first_close.as_mut().now_or_never();
    }
    assert_eq!(
        race_app.open_coordinator(None, None).await.err(),
        Some(UiFfiError::Closed)
    );
    assert_eq!(
        race_app
            .open_view_editor(Some("recent_imports".into()), false)
            .await
            .err(),
        Some(UiFfiError::Closed)
    );

    let second_report = race_app.close().await;
    assert!(
        second_report.clean,
        "owned close drain must complete cleanly even after first observer dropped: {second_report:?}"
    );
    assert_eq!(pre_coord.snapshot_json().err(), Some(UiFfiError::Closed));
    assert_eq!(pre_editor.snapshot().err(), Some(UiFfiError::Closed));

    // Also race `open_view_editor` truly concurrently against `close()` on a fresh app!
    let concurrent_app =
        TroveUiApp::from_library(daemon_lib.clone(), "mac-node-concurrent".into(), None)
            .expect("TroveUiApp for concurrent race");
    let (e1, e2, close_report) = tokio::join!(
        concurrent_app.open_view_editor(Some("recent_imports".into()), false),
        concurrent_app.open_view_editor(Some("rated".into()), false),
        concurrent_app.close(),
    );
    assert!(
        close_report.clean,
        "concurrent close report: {close_report:?}"
    );
    for res in [e1, e2] {
        match res {
            Err(UiFfiError::Closed) => {}
            Ok(editor) => assert_eq!(
                editor.snapshot().err(),
                Some(UiFfiError::Closed),
                "any child created just before close MUST be drained before close() returns"
            ),
            Err(other) => panic!("unexpected error during concurrent close race: {other:?}"),
        }
    }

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
    let coord = ui_app
        .open_coordinator(None, None)
        .await
        .expect("open_coordinator");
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
    let media_pane_id =
        open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&target1)).await;
    let mut stage_states = coord
        .media_stage_states_json(media_pane_id.clone())
        .expect("stage states");
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::OpenTarget { target: target1 }).unwrap(),
        )
        .await
        .unwrap();
    let (_, open1_val): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            json_u64(&v["active_media_generation"]).is_some_and(|g| g >= 1)
        })
        .await;
    let gen1 = json_u64(&open1_val["active_media_generation"]).unwrap();
    let prev_media = coord
        .active_media_for_pane(media_pane_id.clone())
        .expect("gen1 media active");
    assert_eq!(prev_media.info().file.hash, png_manifest.hash);

    // Replace active gen 1 with target 2 -> MUST emit RetireNativeMedia { generation: gen1 }
    // and MUST STILL keep gen 1 open (not yet closed) until NativeMediaRetired arrives!
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::OpenTarget { target: target2 }).unwrap(),
        )
        .await
        .unwrap();
    let retiring: serde_json::Value = serde_json::from_str(
        &coord
            .media_stage_snapshot_json(media_pane_id.clone())
            .unwrap(),
    )
    .unwrap();
    let gen2 = json_u64(&retiring["media_generation"]).unwrap();
    assert!(gen2 > gen1);
    assert!(retiring["active_media_generation"].is_null());
    let pending: serde_json::Value = serde_json::from_str(
        &coord
            .media_stage_pending_work_json(media_pane_id.clone())
            .unwrap(),
    )
    .unwrap();
    let retire_item = pending
        .as_array()
        .unwrap()
        .iter()
        .find(|w| {
            w["work"]["kind"] == "retire_native_media"
                && json_u64(&w["work"]["generation"]) == Some(gen1)
        })
        .expect("RetireNativeMedia must be in pending_work before OpenMedia runs");
    let retire_task: UiTaskRef = serde_json::from_value(retire_item.clone()).unwrap();
    assert!(
        coord.active_media_for_pane(media_pane_id.clone()).is_none(),
        "active_media_for_pane must return None while active_media_generation is null (P1-07)"
    );
    assert_ne!(
        prev_media.media().snapshot().phase,
        MediaPhase::Closed,
        "prev_media MUST NOT be closed before NativeMediaRetired acknowledgement"
    );
    assert!(
        read_media_slice(&prev_media, 0, 16).await.is_ok(),
        "prev_media MUST remain readable before NativeMediaRetired acknowledgement"
    );

    // Acknowledge NativeMediaRetired -> OpenMedia runs prev_media.close() and opens target 2!
    coord
        .complete_media_stage_work_two_phase_json(
            media_pane_id.clone(),
            retire_task.clone(),
            serde_json::to_string(&MediaStageReply::NativeMediaRetired {
                generation: gen1,
                error: None,
            })
            .unwrap(),
        )
        .await
        .expect("complete RetireNativeMedia");
    assert!(
        coord
            .acknowledge_media_stage_work(media_pane_id.clone(), retire_task)
            .unwrap()
    );
    let _ = wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
        json_u64(&v["active_media_generation"]) == Some(gen2)
    })
    .await;
    assert_eq!(
        coord
            .active_media_for_pane(media_pane_id.clone())
            .unwrap()
            .info()
            .file
            .hash,
        png2_manifest.hash
    );

    // 2. Apple P0 #5: BackendClosed { acknowledged: false } finishes IMMEDIATELY in terminal
    //    Closed with clean=false WITHOUT blocking even while a backend is attached & unacknowledged!
    let held_media = coord.active_media_for_pane(media_pane_id.clone()).unwrap();
    let mut attached_backend = held_media
        .media()
        .attach_backend()
        .expect("attach backend that intentionally never acknowledges release");

    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::Close).unwrap(),
        )
        .await
        .unwrap();
    let (_, stop_snap): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "stopping_audio"
        })
        .await;
    let stop_task: UiTaskRef = serde_json::from_value(
        stop_snap["pending_work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["work"]["kind"] == "stop_audio")
            .unwrap()
            .clone(),
    )
    .unwrap();
    coord
        .complete_media_stage_work_two_phase_json(
            media_pane_id.clone(),
            stop_task.clone(),
            serde_json::to_string(&MediaStageReply::AudioStopped { error: None }).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        coord
            .acknowledge_media_stage_work(media_pane_id.clone(), stop_task)
            .unwrap()
    );

    let (_, surf_snap): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "releasing_surfaces"
        })
        .await;
    let surf_task: UiTaskRef = serde_json::from_value(
        surf_snap["pending_work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["work"]["kind"] == "release_surfaces")
            .unwrap()
            .clone(),
    )
    .unwrap();
    coord
        .complete_media_stage_work_two_phase_json(
            media_pane_id.clone(),
            surf_task.clone(),
            serde_json::to_string(&MediaStageReply::SurfacesReleased { error: None }).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        coord
            .acknowledge_media_stage_work(media_pane_id.clone(), surf_task)
            .unwrap()
    );

    let (_, ack_snap): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["close_phase"]["phase"] == "awaiting_backend_ack"
        })
        .await;
    let ack_task: UiTaskRef = serde_json::from_value(
        ack_snap["pending_work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["work"]["kind"] == "await_backend_close")
            .unwrap()
            .clone(),
    )
    .unwrap();

    // Send BackendClosed with `acknowledged: false`!
    coord
        .complete_media_stage_work_two_phase_json(
            media_pane_id.clone(),
            ack_task.clone(),
            r#"{"kind":"backend_closed","acknowledged":false,"error":"renderer unack"}"#.into(),
        )
        .await
        .unwrap();
    assert!(
        coord
            .acknowledge_media_stage_work(media_pane_id.clone(), ack_task)
            .unwrap()
    );
    let _ = wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
        v["close_phase"]["phase"] == "closed"
    })
    .await;
    drop(stage_states);
    let unack_report =
        tokio::time::timeout(Duration::from_secs(5), close_coordinator_with_acks(&coord))
            .await
            .expect("unacknowledged BackendClosed MUST NOT block in close()");
    assert!(!unack_report.clean);
    assert!(
        unack_report
            .errors
            .iter()
            .any(|e| e.contains("renderer unack")),
        "unexpected unack report: {unack_report:?}"
    );
    assert!(
        unack_report
            .errors
            .iter()
            .any(|e| e.contains("backend close unacknowledged; skipped blocking reader close")),
        "unexpected unack report: {unack_report:?}"
    );
    assert!(
        held_media.media().snapshot().close_result.is_none(),
        "coordinator close must return while unacknowledged backend has still not reported Closed"
    );
    // Release the test backend purely so `daemon_lib.close()` at end-of-test can tear down cleanly.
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
    drop(coord);

    // 3. Apple P1 #8: Coordinator view pane RestoreContext restores layout, path, selection,
    //    anchor, and custom ListColumnPreferences atomically!
    let coord2 = ui_app
        .open_coordinator(None, None)
        .await
        .expect("open coord2");
    let _ = coord2
        .reconcile_panes_json()
        .await
        .expect("reconcile coord2");
    let ws2: WorkspaceSnapshot =
        serde_json::from_str(&coord2.workspace_snapshot_json().unwrap()).unwrap();
    let mut view_pane_id = String::new();
    ws2.tabs[&ws2.active_tab_id]
        .root
        .for_each_pane(&mut |pane| {
            if view_pane_id.is_empty() && matches!(pane.kind, PaneKind::View(_)) {
                view_pane_id = pane.pane_id.clone();
            }
        });
    assert!(!view_pane_id.is_empty());

    let mut custom_cols = trove_ui::ListColumnPreferences::default_works_list();
    custom_cols.columns.swap(0, 1);
    custom_cols.columns[1].width = 333.0;
    let mut restored_states = coord2
        .view_states_json(view_pane_id.clone())
        .expect("view_states_json");
    coord2
        .dispatch_view_json(
            view_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RestoreContext {
                layout: trove_core::library::views::ViewLayout::Column,
                path: vec!["Archive".into(), "2026".into()],
                query_override: None,
                selection: Some(w1_id.clone()),
                anchor: Some(w1_id.clone()),
                list_column_prefs: Some(custom_cols),
            })
            .unwrap(),
        )
        .await
        .expect("RestoreContext");
    let (_, restored_snap) = wait_json_stream(&mut restored_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && s.layout == trove_core::library::views::ViewLayout::Column
            && s.selection.as_deref() == Some(w1_id.as_str())
    })
    .await;
    assert_eq!(
        restored_snap.path,
        vec!["Archive".to_owned(), "2026".to_owned()]
    );
    assert_eq!(
        restored_snap.list_columns.visible_columns[0].field_key,
        "work.rating100"
    );
    assert_eq!(restored_snap.list_columns.visible_columns[1].width, 333.0);
    drop(restored_states);

    // 4. Web P1 #14: ActionCenter rejects disguised category AND enforces read_only_ceiling!
    let ac_obs = coord2
        .observe_action_center()
        .expect("observe_action_center");
    let mut ac_facts = ac_obs.facts().expect("ac facts");
    coord2
        .dispatch_action_json(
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

    coord2
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::SetReadOnlyCeiling { read_only: true }).unwrap(),
        )
        .await
        .unwrap();
    coord2
        .dispatch_action_json(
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

    // 5. Wave 3B P1 #18: open_batch_view_in_pane opens ONLY the requested authorized Work ID!
    let mut batch_states = coord2
        .view_states_json(view_pane_id.clone())
        .expect("batch view states");
    coord2
        .open_batch_view_in_pane(
            view_pane_id.clone(),
            "run-imported-77".into(),
            vec![w2_id.clone()],
            Vec::new(),
            Vec::new(),
        )
        .await
        .expect("open_batch_view_in_pane");
    let (_, batch_snap) = wait_json_stream(&mut batch_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && s.batch_context
                .as_ref()
                .is_some_and(|ctx| ctx.run_command_id == "run-imported-77")
    })
    .await;
    assert_eq!(batch_snap.rows.len(), 1);
    assert_eq!(batch_snap.rows[0].work_id.as_deref(), Some(w2_id.as_str()));
    drop(batch_states);
    let coord2_close = close_coordinator_with_acks(&coord2).await;
    assert!(coord2_close.clean, "coord2 close: {coord2_close:?}");

    let app_close = ui_app.close().await;
    assert!(app_close.clean, "ui_app close: {app_close:?}");
    let lib_close = daemon_lib.close().await;
    assert_eq!(lib_close.first_error, None);
    drop(direct_lib);
    drop(owner);
    host.close().await.expect("close host");
}

// ============================================================================
// P0-2 Mandatory Reverse-Case Revocation Tests & P1 UI Wiring Integration Tests
// ============================================================================

/// Deterministic noisy RGBA PNG spanning > 2 CAS chunks (`> 512 KiB`) so tests can
/// warm-cache chunk 0 while keeping chunk 1 cold (cache miss).
fn generate_multichunk_png(width: u32, height: u32, seed: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut buf, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().expect("png header");
        let mut pixels = vec![0u8; (width * height * 4) as usize];
        let mut x = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        for chunk in pixels.as_chunks_mut::<4>().0.iter_mut() {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            let v = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
            chunk[0] = (v & 0xff) as u8;
            chunk[1] = ((v >> 8) & 0xff) as u8;
            chunk[2] = ((v >> 16) & 0xff) as u8;
            chunk[3] = 255;
        }
        writer.write_image_data(&pixels).expect("png pixels");
    }
    assert!(
        buf.len() > CHUNK_SIZE * 2 + 256,
        "multichunk PNG must exceed 2 CAS chunks, got {} bytes",
        buf.len()
    );
    buf
}

async fn read_session_slice(
    session: &TroveMediaSession,
    offset: u64,
    length: u32,
) -> Result<Vec<u8>, MediaError> {
    let generation = session.snapshot().generation;
    let task = session.read_at(generation, offset, length, WorkPriority::Visible)?;
    let buffer = tokio::time::timeout(DEADLINE, task.wait())
        .await
        .expect("media session read timeout")?;
    let mut bytes = vec![0u8; buffer.length() as usize];
    buffer.copy_into(&mut bytes)?;
    Ok(bytes)
}

async fn wait_session_closed(session: &TroveMediaSession) {
    if session.snapshot().phase == MediaPhase::Closed {
        return;
    }
    let mut states = session.states();
    tokio::time::timeout(DEADLINE, async {
        while let Some(item) = states.next().await {
            let state = item.expect("media state stream");
            if state.phase == MediaPhase::Closed {
                return;
            }
        }
        assert_eq!(
            session.snapshot().phase,
            MediaPhase::Closed,
            "media session must reach MediaPhase::Closed after revocation"
        );
    })
    .await
    .expect("timed out waiting for revoked MediaSession to close and recycle");
}

struct TestPreviewMapping {
    output_item_id: String,
    output_file: ItemFile,
    orig_w: u32,
    orig_h: u32,
    out_w: u32,
    out_h: u32,
}

/// Deterministic real Connect `ImagePreview` service backed by a real `Owner` + `FileStore` CAS
/// so tests exercise `TroveLibrary::preview_image` and `TroveLibrary::select_image().prepare_preview()`
/// over real UDS and real paired HTTPS without external image-tool env binaries.
struct TestImagePreviewService {
    owner: Arc<weft_core::service::Owner>,
    workspace_id: String,
    producer_node_id: String,
    mappings: std::sync::Mutex<std::collections::BTreeMap<String, TestPreviewMapping>>,
}

impl TestImagePreviewService {
    fn new(
        owner: Arc<weft_core::service::Owner>,
        workspace_id: impl Into<String>,
        producer_node_id: impl Into<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            owner,
            workspace_id: workspace_id.into(),
            producer_node_id: producer_node_id.into(),
            mappings: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        })
    }

    fn register_mapping(&self, source_item_id: String, mapping: TestPreviewMapping) {
        self.mappings
            .lock()
            .expect("mappings lock")
            .insert(source_item_id, mapping);
    }
}

impl trove_core::library::preview::api::ImagePreview for TestImagePreviewService {
    async fn thumbnail(
        &self,
        _context: connectrpc::RequestContext,
        request: connectrpc::ServiceRequest<
            '_,
            trove_core::library::preview::api::ThumbnailRequest,
        >,
    ) -> connectrpc::ServiceResult<
        connectrpc::ServiceStream<
            impl connectrpc::Encodable<trove_core::library::preview::api::PreviewEvent> + Send + use<>,
        >,
    > {
        use trove_core::library::preview::{
            ImagePixelSize, ImageSourceMetadata, PreviewEvent, PreviewFailure, PreviewFailureCode,
            PreviewFinished, PreviewOperation, PreviewReady, PreviewRequest, RECIPE_VERSION,
            ReadyPreview, THUMBNAIL_MAX_EDGE, ThumbnailRequest,
        };
        let req: ThumbnailRequest = request.to_owned_message().try_into()?;
        req.validate()?;
        if req.workspace_id != self.workspace_id {
            return Err(connectrpc::ConnectError::permission_denied(
                "wrong workspace",
            ));
        }
        let op = PreviewOperation {
            producer_node_id: self.producer_node_id.clone(),
            operation_id: uuid::Uuid::now_v7().to_string(),
            request: PreviewRequest::Thumbnail(req.clone()),
        };
        let space = weft_core::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: self.workspace_id.clone(),
        };
        let source_meta = self
            .owner
            .item_get_file_meta(weft_core::items::GetItem {
                space,
                item_id: req.source_item_id.clone(),
            })
            .await;
        let outcome = match source_meta {
            Ok(actual) if actual == req.expected => {
                let mapped = {
                    let guard = self.mappings.lock().expect("mappings lock");
                    guard.get(&req.source_item_id).map(|m| TestPreviewMapping {
                        output_item_id: m.output_item_id.clone(),
                        output_file: m.output_file.clone(),
                        orig_w: m.orig_w,
                        orig_h: m.orig_h,
                        out_w: m.out_w,
                        out_h: m.out_h,
                    })
                };
                match mapped {
                    Some(m) => Ok(PreviewReady::Thumbnail(ReadyPreview {
                        output_item_id: m.output_item_id,
                        published_file: m.output_file,
                        recipe_key: "a".repeat(64),
                        recipe_version: RECIPE_VERSION,
                        max_edge: THUMBNAIL_MAX_EDGE,
                        producer_artifact: "b".repeat(64),
                        publication_command_id: "c".repeat(64),
                        reused: true,
                        original_metadata: ImageSourceMetadata {
                            stored_width: m.orig_w,
                            stored_height: m.orig_h,
                            exif_orientation: 1,
                            oriented_width: m.orig_w,
                            oriented_height: m.orig_h,
                        },
                        output_pixels: ImagePixelSize {
                            width: m.out_w,
                            height: m.out_h,
                        },
                    })),
                    None => Err(PreviewFailure {
                        primary: PreviewFailureCode::NotReady,
                        cleanup: Vec::new(),
                    }),
                }
            }
            Ok(_) => Err(PreviewFailure {
                primary: PreviewFailureCode::VersionChanged,
                cleanup: Vec::new(),
            }),
            Err(_) => Err(PreviewFailure {
                primary: PreviewFailureCode::NotReady,
                cleanup: Vec::new(),
            }),
        };
        let events = vec![
            trove_core::library::preview::api::PreviewEvent::try_from(PreviewEvent::Accepted(
                op.clone(),
            )),
            trove_core::library::preview::api::PreviewEvent::try_from(PreviewEvent::Finished(
                Box::new(PreviewFinished {
                    operation: op,
                    outcome,
                }),
            )),
        ];
        Ok(connectrpc::Response::stream(futures::stream::iter(events)))
    }

    async fn tile(
        &self,
        _context: connectrpc::RequestContext,
        _request: connectrpc::ServiceRequest<'_, trove_core::library::preview::api::TileRequest>,
    ) -> connectrpc::ServiceResult<
        connectrpc::ServiceStream<
            impl connectrpc::Encodable<trove_core::library::preview::api::PreviewEvent> + Send + use<>,
        >,
    > {
        let stream: futures::stream::Empty<
            Result<trove_core::library::preview::api::PreviewEvent, connectrpc::ConnectError>,
        > = futures::stream::empty();
        if true {
            return Err(connectrpc::ConnectError::unimplemented(
                "tile not used in test",
            ));
        }
        Ok(connectrpc::Response::stream(stream))
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        _context: connectrpc::RequestContext,
        request: connectrpc::ServiceRequest<
            '_,
            trove_core::library::preview::api::PreviewOperation,
        >,
    ) -> connectrpc::ServiceResult<
        impl connectrpc::Encodable<trove_core::library::preview::api::PreviewFinished> + Send + use<'a>,
    > {
        use trove_core::library::preview::{
            PreviewFailure, PreviewFailureCode, PreviewFinished, PreviewOperation,
        };
        let op: PreviewOperation = request.to_owned_message().try_into()?;
        let finished = PreviewFinished {
            operation: op,
            outcome: Err(PreviewFailure {
                primary: PreviewFailureCode::Cancelled,
                cleanup: Vec::new(),
            }),
        };
        Ok(connectrpc::Response::new(
            trove_core::library::preview::api::PreviewFinished::try_from(finished)?,
        ))
    }
}

async fn seed_file_item(
    host: &TroveHost,
    lib: &Library,
    staging: &Path,
    cmd_id: &str,
    name: &str,
    bytes: &[u8],
    media_type: &str,
) -> (String, ItemFile) {
    let manifest = import_blob(host, staging, name, bytes).await;
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: media_type.into(),
    };
    let created = lib
        .apply(
            cmd_id.into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "f".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: name.into(),
                properties: ItemProperties::new(),
                file: Some(file.clone()),
            }],
        )
        .await
        .expect("create file item")
        .created_items;
    let item_id = created["f"].clone();
    host.files()
        .owner()
        .item_mark_local_ready(lib.space(), item_id.clone())
        .await
        .expect("mark item local ready");
    (item_id, file)
}

#[tokio::test]
async fn p0_2_live_local_pairing_revocation_recycles_open_original_and_preview_handles() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let remote_root = tmp.path().join("remote-host");
    let local_root = tmp.path().join("local-host");
    let staging = tmp.path().join("staging");
    let pair_cache = tmp.path().join("pair-cache");
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::create_dir_all(&pair_cache).unwrap();

    // 1. Start real remote HTTPS peer with real Owner, FileStore CAS, AND real ImagePreview RPC.
    let remote_host = TroveHost::initialize(host_config(remote_root))
        .await
        .expect("init remote host");
    let remote_owner = remote_host.files().owner().clone();
    let remote_client = weft_core::client::Client::direct(remote_owner.clone());
    let remote_lib = Library::new(remote_client, WS_P0);

    let orig_bytes = generate_multichunk_png(480, 480, 11);
    let preview_bytes = generate_multichunk_png(440, 440, 22);
    let (orig_id, orig_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "p02-pair:orig",
        "pair-orig.png",
        &orig_bytes,
        "image/png",
    )
    .await;
    let (prev_id, prev_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "p02-pair:prev",
        "pair-prev.png",
        &preview_bytes,
        "image/png",
    )
    .await;

    let preview_svc = TestImagePreviewService::new(remote_owner.clone(), WS_P0, "remote-nas");
    preview_svc.register_mapping(
        orig_id.clone(),
        TestPreviewMapping {
            output_item_id: prev_id.clone(),
            output_file: prev_file.clone(),
            orig_w: 480,
            orig_h: 480,
            out_w: 440,
            out_h: 440,
        },
    );

    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let bearer_token = "e".repeat(64);
    let lan =
        weft_core::lan::LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), &bearer_token)
            .expect("LanConfig");
    let lan = remote_host
        .files()
        .with_lan_files(lan, "trove", WS_P0)
        .expect("attach LAN files");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS listener");
    let remote_url = format!(
        "https://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    );
    let lan_stop = weft_core::CancellationToken::new();
    let lan_stop_task = lan_stop.clone();
    let lan_router = trove_core::library::preview::register(
        weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            remote_owner.clone(),
            false,
            "trove",
            WS_P0,
        )),
        preview_svc.clone(),
    );
    let lan_service = weft_core::rpc::configured_service(lan_router);
    let lan_task = tokio::spawn(async move {
        let _ = weft_core::lan::serve_lan_service(listener, lan_service, lan_stop_task, lan).await;
    });

    // 2. Launch local daemon with enabled pairing "lan-peer".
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
            base_url: remote_url.clone(),
            trusted_cert_pem: cert_pem.clone(),
            bearer_token: bearer_token.clone(),
            enabled: true,
            ssh_loopback: false,
            ..Default::default()
        })
        .await
        .expect("enable pairing on local daemon");

    // 3. Connect paired client and open BOTH original (warm + cold) AND derived preview (warm + cold).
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
    .expect("connect paired library");

    let target = LibraryMediaOpenTarget {
        item_id: orig_id.clone(),
        entry_id: String::new(),
        display_name: "pair-orig.png".into(),
        expected_hash: orig_file.hash.clone(),
        expected_size: orig_file.size,
        media_type: "image/png".into(),
    };
    let orig_warm = paired_lib
        .open_media_target(target.clone())
        .await
        .expect("open orig warm");
    let orig_cold = paired_lib
        .open_media_target(target.clone())
        .await
        .expect("open orig cold");
    // Warm ONLY chunk 0 of original (leave chunk 1 uncached!).
    assert_eq!(
        read_media_slice(&orig_warm, 0, 64)
            .await
            .expect("warm orig chunk 0"),
        &orig_bytes[..64]
    );

    let orig_for_preview = paired_lib
        .open_media_target(target.clone())
        .await
        .expect("open orig handle consumed by preview_image");
    let prev_warm = paired_lib
        .preview_image(orig_for_preview)
        .await
        .expect("open derived preview via preview_image");
    assert_eq!(
        read_media_slice(&prev_warm, 0, 64)
            .await
            .expect("warm preview chunk 0"),
        &preview_bytes[..64]
    );
    let orig_for_select = paired_lib
        .open_media_target(target.clone())
        .await
        .expect("open orig handle consumed by select_image");
    let img_sel = paired_lib
        .select_image(orig_for_select)
        .expect("select_image");
    let prev_cold = img_sel
        .prepare_preview()
        .await
        .expect("prepare_preview derived output");

    // 4. Disable local pairing on daemon WHILE remote HTTPS peer's bearer token remains 100% valid!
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
            enabled: false,
            ssh_loopback: false,
            ..Default::default()
        })
        .await
        .expect("disable pairing on local daemon");

    // 5a. Warm-cached chunk-0 read on original MUST fail closed AND recycle handle!
    assert_eq!(
        read_media_slice(&orig_warm, 0, 64)
            .await
            .expect_err("warm chunk-0 read on original MUST fail after local pairing disabled"),
        MediaError::Io
    );
    wait_session_closed(&orig_warm.media()).await;
    assert_eq!(
        read_media_slice(&orig_warm, 0, 16)
            .await
            .expect_err("subsequent read on recycled handle must return Closed"),
        MediaError::Closed
    );

    // 5b. Cold cache-miss chunk-1 read on original MUST fail closed AND recycle handle!
    assert_eq!(
        read_media_slice(&orig_cold, CHUNK_SIZE as u64, 64)
            .await
            .expect_err("cold chunk-1 miss on original MUST fail after local pairing disabled"),
        MediaError::Io
    );
    wait_session_closed(&orig_cold.media()).await;

    // 5c. Warm-cached chunk-0 read on derived preview MUST fail closed AND recycle handle!
    assert_eq!(
        read_media_slice(&prev_warm, 0, 64).await.expect_err(
            "warm chunk-0 hit on derived preview MUST fail after local pairing disabled"
        ),
        MediaError::Io
    );
    wait_session_closed(&prev_warm.media()).await;

    // 5d. Cold cache-miss chunk-1 read on select_image derived preview MUST fail closed AND recycle!
    assert_eq!(
        read_session_slice(&prev_cold.media(), CHUNK_SIZE as u64, 64)
            .await
            .expect_err(
                "cold chunk-1 miss on select_image preview MUST fail after pairing disabled"
            ),
        MediaError::Io
    );
    wait_session_closed(&prev_cold.media()).await;

    // 5e. Re-opening original AND re-connecting MUST fail closed!
    let reopen_err = paired_lib
        .open_media_target(target)
        .await
        .err()
        .expect("reopen original after local pairing disabled MUST fail closed");
    assert_eq!(reopen_err, LibraryError::PermissionDenied);

    let reconnect_err = TroveLibrary::connect_daemon(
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
    .err()
    .expect("connect_daemon while pairing disabled MUST fail closed");
    assert_eq!(reconnect_err, LibraryError::PermissionDenied);

    let img_close = img_sel.owned_cancel_and_wait().await;
    assert!(img_close.media_drained);
    let lib_close = paired_lib.close().await;
    assert!(
        lib_close.cache_closed && lib_close.client_local_drained,
        "paired_lib close must recycle every FileCache reader and local client stream cleanly: {lib_close:?}"
    );
    lan_stop.cancel();
    let _ = lan_task.await;
    local_host.close().await.expect("close local host");
    drop(remote_lib);
    drop(remote_owner);
    remote_host.close().await.expect("close remote host");
}

#[tokio::test]
async fn p0_2_derived_preview_and_original_item_binding_revocation_local_and_pair() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let staging = tmp.path().join("staging");
    std::fs::create_dir_all(&staging).unwrap();

    // =========================================================================
    // Phase 1: Local UDS (grant-scoped) with real ImagePreview service
    // =========================================================================
    {
        let uds_root = tmp.path().join("uds-host");
        let uds_cache = tmp.path().join("uds-cache");
        std::fs::create_dir_all(&uds_cache).unwrap();
        let uds_host = TroveHost::initialize(host_config(uds_root))
            .await
            .expect("init uds host");
        let uds_owner = uds_host.files().owner().clone();
        let uds_direct = weft_core::client::Client::direct(uds_owner.clone());
        let uds_lib_direct = Library::new(uds_direct, WS_P0);

        let orig_a_bytes = generate_multichunk_png(460, 460, 101);
        let prev_a_bytes = generate_multichunk_png(430, 430, 102);
        let orig_b_bytes = generate_multichunk_png(460, 460, 201);
        let prev_b_bytes = generate_multichunk_png(430, 430, 202);

        let (orig_a_id, orig_a_file) = seed_file_item(
            &uds_host,
            &uds_lib_direct,
            &staging,
            "uds:orig-a",
            "uds-orig-a.png",
            &orig_a_bytes,
            "image/png",
        )
        .await;
        let (prev_a_id, prev_a_file) = seed_file_item(
            &uds_host,
            &uds_lib_direct,
            &staging,
            "uds:prev-a",
            "uds-prev-a.png",
            &prev_a_bytes,
            "image/png",
        )
        .await;
        let (orig_b_id, orig_b_file) = seed_file_item(
            &uds_host,
            &uds_lib_direct,
            &staging,
            "uds:orig-b",
            "uds-orig-b.png",
            &orig_b_bytes,
            "image/png",
        )
        .await;
        let (prev_b_id, prev_b_file) = seed_file_item(
            &uds_host,
            &uds_lib_direct,
            &staging,
            "uds:prev-b",
            "uds-prev-b.png",
            &prev_b_bytes,
            "image/png",
        )
        .await;

        let uds_preview = TestImagePreviewService::new(uds_owner.clone(), WS_P0, "local-uds");
        uds_preview.register_mapping(
            orig_a_id.clone(),
            TestPreviewMapping {
                output_item_id: prev_a_id.clone(),
                output_file: prev_a_file.clone(),
                orig_w: 460,
                orig_h: 460,
                out_w: 430,
                out_h: 430,
            },
        );
        uds_preview.register_mapping(
            orig_b_id.clone(),
            TestPreviewMapping {
                output_item_id: prev_b_id.clone(),
                output_file: prev_b_file.clone(),
                orig_w: 460,
                orig_h: 460,
                out_w: 430,
                out_h: 430,
            },
        );

        let sock_path = tmp.path().join("p02-uds-platform.sock");
        let uds_listener = tokio::net::UnixListener::bind(&sock_path).expect("bind uds sock");
        let uds_stop = weft_core::CancellationToken::new();
        let uds_stop_task = uds_stop.clone();
        let grant_token = "d".repeat(64);
        let expected_grant = grant_token.clone();
        let file_http =
            weft_core::file_http::FileHttp::new(uds_owner.files().expect("uds files").store());
        let file_access = weft_core::server::UnixFileAccess::scoped(
            file_http,
            Arc::new(move |ctx, _hash| {
                let ok = ctx
                    .header("x-trove-file-grant")
                    .and_then(|v| v.to_str().ok())
                    == Some(expected_grant.as_str());
                Box::pin(async move {
                    if ok {
                        Ok(None)
                    } else {
                        Err(weft_core::ConnectError::permission_denied(
                            "missing grant token",
                        ))
                    }
                })
            }),
        );
        let uds_router = trove_core::library::preview::register(
            weft_core::rpc::router(weft_core::rpc::Handler::local_owner(uds_owner.clone())),
            uds_preview.clone(),
        );
        let uds_service = weft_core::rpc::configured_service(uds_router);
        let uds_task = tokio::spawn(async move {
            let _ = weft_core::server::serve_unix_service_with_files(
                uds_listener,
                uds_service,
                Some(file_access),
                uds_stop_task,
            )
            .await;
        });

        let uds_client_lib = TroveLibrary::connect_daemon(
            sock_path.to_str().unwrap().into(),
            None,
            WS_P0.into(),
            Some(grant_token),
            uds_cache.to_str().unwrap().into(),
            LibraryLocation::Local,
        )
        .await
        .expect("connect uds daemon client");

        // Case 1a (Local UDS): Delete DERIVED preview output Item while original Item & CAS blob remain!
        let target_a = LibraryMediaOpenTarget {
            item_id: orig_a_id.clone(),
            entry_id: String::new(),
            display_name: "uds-orig-a.png".into(),
            expected_hash: orig_a_file.hash.clone(),
            expected_size: orig_a_file.size,
            media_type: "image/png".into(),
        };
        let orig_a = uds_client_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open uds orig_a");
        let orig_a_for_prev = uds_client_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open uds orig_a_for_prev");
        let prev_a_warm = uds_client_lib
            .preview_image(orig_a_for_prev)
            .await
            .expect("open uds prev_a_warm");
        assert_eq!(
            read_media_slice(&prev_a_warm, 0, 64)
                .await
                .expect("warm uds prev_a chunk 0"),
            &prev_a_bytes[..64]
        );
        let orig_a_for_select = uds_client_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open uds orig_a_for_select");
        let sel_a = uds_client_lib
            .select_image(orig_a_for_select)
            .expect("select_image a");
        let prev_a_cold = sel_a
            .prepare_preview()
            .await
            .expect("prepare_preview prev_a_cold");

        // Delete ONLY the derived output Item `prev_a_id` (CAS blob & `orig_a_id` remain intact!).
        uds_lib_direct
            .apply(
                "uds:delete-prev-a".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(prev_a_id.clone()),
                }],
            )
            .await
            .expect("delete derived prev_a item");

        assert_eq!(
            read_media_slice(&prev_a_warm, 0, 64)
                .await
                .expect_err("Local UDS warm chunk-0 hit on deleted derived preview MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&prev_a_warm.media()).await;
        assert_eq!(
            read_session_slice(&prev_a_cold.media(), CHUNK_SIZE as u64, 64)
                .await
                .expect_err("Local UDS cold chunk-1 miss on deleted derived preview MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&prev_a_cold.media()).await;
        let orig_a_reopen_prev = uds_client_lib
            .open_media_target(target_a)
            .await
            .expect("open orig_a for preview reopen check");
        let reopen_prev_a_err = uds_client_lib
            .preview_image(orig_a_reopen_prev)
            .await
            .err()
            .expect("reopening derived preview after output Item deletion MUST fail closed");
        assert!(
            matches!(
                reopen_prev_a_err,
                LibraryError::NotFound
                    | LibraryError::VersionChanged
                    | LibraryError::PermissionDenied
            ),
            "unexpected reopen derived preview error: {reopen_prev_a_err:?}"
        );
        // Original A itself is still valid and readable.
        assert_eq!(
            read_media_slice(&orig_a, 0, 64)
                .await
                .expect("orig_a stays readable"),
            &orig_a_bytes[..64]
        );
        let _ = sel_a.owned_cancel_and_wait().await;
        let _ = orig_a.close().await;

        // Case 1b (Local UDS): Delete ORIGINAL source Item while derived preview Item & CAS blobs remain!
        let target_b = LibraryMediaOpenTarget {
            item_id: orig_b_id.clone(),
            entry_id: String::new(),
            display_name: "uds-orig-b.png".into(),
            expected_hash: orig_b_file.hash.clone(),
            expected_size: orig_b_file.size,
            media_type: "image/png".into(),
        };
        let orig_b_warm = uds_client_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open uds orig_b_warm");
        let orig_b_cold = uds_client_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open uds orig_b_cold");
        assert_eq!(
            read_media_slice(&orig_b_warm, 0, 64)
                .await
                .expect("warm uds orig_b chunk 0"),
            &orig_b_bytes[..64]
        );
        let orig_b_for_prev = uds_client_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open uds orig_b_for_prev");
        let prev_b_warm = uds_client_lib
            .preview_image(orig_b_for_prev)
            .await
            .expect("open uds prev_b_warm");
        assert_eq!(
            read_media_slice(&prev_b_warm, 0, 64)
                .await
                .expect("warm uds prev_b chunk 0"),
            &prev_b_bytes[..64]
        );
        let orig_b_for_select = uds_client_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open uds orig_b_for_select");
        let sel_b = uds_client_lib
            .select_image(orig_b_for_select)
            .expect("select_image b");
        let prev_b_cold = sel_b
            .prepare_preview()
            .await
            .expect("prepare_preview prev_b_cold");

        // Delete ONLY the original source Item `orig_b_id` (`prev_b_id` & CAS blobs remain!).
        uds_lib_direct
            .apply(
                "uds:delete-orig-b".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(orig_b_id.clone()),
                }],
            )
            .await
            .expect("delete orig_b item");

        assert_eq!(
            read_media_slice(&orig_b_warm, 0, 64)
                .await
                .expect_err("Local UDS warm hit on deleted original MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&orig_b_warm.media()).await;
        assert_eq!(
            read_media_slice(&orig_b_cold, CHUNK_SIZE as u64, 64)
                .await
                .expect_err("Local UDS cold miss on deleted original MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&orig_b_cold.media()).await;
        assert_eq!(
            read_media_slice(&prev_b_warm, 0, 64).await.expect_err(
                "Local UDS warm hit on derived preview MUST fail when source Item deleted"
            ),
            MediaError::Io
        );
        wait_session_closed(&prev_b_warm.media()).await;
        let prev_b_cold_err = read_session_slice(&prev_b_cold.media(), CHUNK_SIZE as u64, 64)
            .await
            .expect_err(
                "Local UDS cold miss on derived preview MUST fail when source Item deleted",
            );
        assert!(
            matches!(prev_b_cold_err, MediaError::Io | MediaError::Closed),
            "expected Io or proactive watch Closed on deleted source derived preview, got {prev_b_cold_err:?}"
        );
        wait_session_closed(&prev_b_cold.media()).await;
        let reopen_orig_b_err = uds_client_lib
            .open_media_target(target_b)
            .await
            .err()
            .expect("reopen orig_b after deletion MUST fail");
        assert!(matches!(
            reopen_orig_b_err,
            LibraryError::NotFound | LibraryError::PermissionDenied
        ));

        let _ = sel_b.owned_cancel_and_wait().await;
        let close = uds_client_lib.close().await;
        assert!(
            close.cache_closed && close.client_local_drained,
            "uds_client_lib close must recycle all FileCache readers cleanly: {close:?}"
        );
        uds_stop.cancel();
        let _ = uds_task.await;
        drop(uds_lib_direct);
        drop(uds_owner);
        uds_host.close().await.expect("close uds host");
    }

    // =========================================================================
    // Phase 2: Paired HTTPS with real ImagePreview service
    // =========================================================================
    {
        let remote_root = tmp.path().join("pair-remote-host");
        let local_root = tmp.path().join("pair-local-host");
        let pair_cache = tmp.path().join("pair-derived-cache");
        std::fs::create_dir_all(&pair_cache).unwrap();

        let remote_host = TroveHost::initialize(host_config(remote_root))
            .await
            .expect("init remote host");
        let remote_owner = remote_host.files().owner().clone();
        let remote_lib = Library::new(
            weft_core::client::Client::direct(remote_owner.clone()),
            WS_P0,
        );

        let orig_a_bytes = generate_multichunk_png(460, 460, 301);
        let prev_a_bytes = generate_multichunk_png(430, 430, 302);
        let orig_b_bytes = generate_multichunk_png(460, 460, 401);
        let prev_b_bytes = generate_multichunk_png(430, 430, 402);

        let (orig_a_id, orig_a_file) = seed_file_item(
            &remote_host,
            &remote_lib,
            &staging,
            "pair:orig-a",
            "pair-orig-a.png",
            &orig_a_bytes,
            "image/png",
        )
        .await;
        let (prev_a_id, prev_a_file) = seed_file_item(
            &remote_host,
            &remote_lib,
            &staging,
            "pair:prev-a",
            "pair-prev-a.png",
            &prev_a_bytes,
            "image/png",
        )
        .await;
        let (orig_b_id, orig_b_file) = seed_file_item(
            &remote_host,
            &remote_lib,
            &staging,
            "pair:orig-b",
            "pair-orig-b.png",
            &orig_b_bytes,
            "image/png",
        )
        .await;
        let (prev_b_id, prev_b_file) = seed_file_item(
            &remote_host,
            &remote_lib,
            &staging,
            "pair:prev-b",
            "pair-prev-b.png",
            &prev_b_bytes,
            "image/png",
        )
        .await;

        let pair_preview = TestImagePreviewService::new(remote_owner.clone(), WS_P0, "nas-pair");
        pair_preview.register_mapping(
            orig_a_id.clone(),
            TestPreviewMapping {
                output_item_id: prev_a_id.clone(),
                output_file: prev_a_file.clone(),
                orig_w: 460,
                orig_h: 460,
                out_w: 430,
                out_h: 430,
            },
        );
        pair_preview.register_mapping(
            orig_b_id.clone(),
            TestPreviewMapping {
                output_item_id: prev_b_id.clone(),
                output_file: prev_b_file.clone(),
                orig_w: 460,
                orig_h: 460,
                out_w: 430,
                out_h: 430,
            },
        );

        let cert =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed");
        let cert_pem = cert.cert.pem();
        let key_pem = cert.signing_key.serialize_pem();
        let bearer_token = "f".repeat(64);
        let lan = weft_core::lan::LanConfig::from_pem(
            cert_pem.as_bytes(),
            key_pem.as_bytes(),
            &bearer_token,
        )
        .expect("LanConfig");
        let lan = remote_host
            .files()
            .with_lan_files(lan, "trove", WS_P0)
            .expect("attach LAN files");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind HTTPS listener");
        let remote_url = format!(
            "https://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        );
        let lan_stop = weft_core::CancellationToken::new();
        let lan_stop_task = lan_stop.clone();
        let lan_router = trove_core::library::preview::register(
            weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
                remote_owner.clone(),
                false,
                "trove",
                WS_P0,
            )),
            pair_preview.clone(),
        );
        let lan_service = weft_core::rpc::configured_service(lan_router);
        let lan_task = tokio::spawn(async move {
            let _ =
                weft_core::lan::serve_lan_service(listener, lan_service, lan_stop_task, lan).await;
        });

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
                pairing_id: "pair-derived".into(),
                base_url: remote_url,
                trusted_cert_pem: cert_pem,
                bearer_token,
                enabled: true,
                ssh_loopback: false,
                ..Default::default()
            })
            .await
            .expect("register pairing");

        let paired_lib = TroveLibrary::connect_daemon(
            local_endpoints.platform.to_str().unwrap().into(),
            Some(local_endpoints.management.to_str().unwrap().into()),
            WS_P0.into(),
            None,
            pair_cache.to_str().unwrap().into(),
            LibraryLocation::Pair {
                pairing_id: "pair-derived".into(),
            },
        )
        .await
        .expect("connect paired library");

        // Case 2a (Pair HTTPS): Delete DERIVED preview output Item while original & CAS remain!
        let target_a = LibraryMediaOpenTarget {
            item_id: orig_a_id.clone(),
            entry_id: String::new(),
            display_name: "pair-orig-a.png".into(),
            expected_hash: orig_a_file.hash.clone(),
            expected_size: orig_a_file.size,
            media_type: "image/png".into(),
        };
        let orig_a = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open pair orig_a");
        let orig_a_for_prev = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open pair orig_a_for_prev");
        let prev_a_warm = paired_lib
            .preview_image(orig_a_for_prev)
            .await
            .expect("open pair prev_a_warm");
        assert_eq!(
            read_media_slice(&prev_a_warm, 0, 64)
                .await
                .expect("warm pair prev_a chunk 0"),
            &prev_a_bytes[..64]
        );
        let orig_a_for_select = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open pair orig_a_for_select");
        let sel_a = paired_lib
            .select_image(orig_a_for_select)
            .expect("select_image pair a");
        let prev_a_cold = sel_a
            .prepare_preview()
            .await
            .expect("prepare_preview pair prev_a_cold");

        remote_lib
            .apply(
                "pair:delete-prev-a".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(prev_a_id.clone()),
                }],
            )
            .await
            .expect("delete remote prev_a");

        assert_eq!(
            read_media_slice(&prev_a_warm, 0, 64)
                .await
                .expect_err("Pair warm hit on deleted derived preview MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&prev_a_warm.media()).await;
        assert_eq!(
            read_session_slice(&prev_a_cold.media(), CHUNK_SIZE as u64, 64)
                .await
                .expect_err("Pair cold miss on deleted derived preview MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&prev_a_cold.media()).await;
        let orig_a_reopen = paired_lib
            .open_media_target(target_a)
            .await
            .expect("open pair orig_a for reopen check");
        assert!(paired_lib.preview_image(orig_a_reopen).await.is_err());
        let _ = sel_a.owned_cancel_and_wait().await;
        let _ = orig_a.close().await;

        // Case 2b (Pair HTTPS): Delete ORIGINAL source Item while derived preview Item & CAS remain!
        let target_b = LibraryMediaOpenTarget {
            item_id: orig_b_id.clone(),
            entry_id: String::new(),
            display_name: "pair-orig-b.png".into(),
            expected_hash: orig_b_file.hash.clone(),
            expected_size: orig_b_file.size,
            media_type: "image/png".into(),
        };
        let orig_b_warm = paired_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open pair orig_b_warm");
        let orig_b_cold = paired_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open pair orig_b_cold");
        assert_eq!(
            read_media_slice(&orig_b_warm, 0, 64)
                .await
                .expect("warm pair orig_b chunk 0"),
            &orig_b_bytes[..64]
        );
        let orig_b_for_prev = paired_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open pair orig_b_for_prev");
        let prev_b_warm = paired_lib
            .preview_image(orig_b_for_prev)
            .await
            .expect("open pair prev_b_warm");
        assert_eq!(
            read_media_slice(&prev_b_warm, 0, 64)
                .await
                .expect("warm pair prev_b chunk 0"),
            &prev_b_bytes[..64]
        );
        let orig_b_for_select = paired_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open pair orig_b_for_select");
        let sel_b = paired_lib
            .select_image(orig_b_for_select)
            .expect("select_image pair b");
        let prev_b_cold = sel_b
            .prepare_preview()
            .await
            .expect("prepare_preview pair prev_b_cold");

        remote_lib
            .apply(
                "pair:delete-orig-b".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(orig_b_id.clone()),
                }],
            )
            .await
            .expect("delete remote orig_b");

        assert_eq!(
            read_media_slice(&orig_b_warm, 0, 64)
                .await
                .expect_err("Pair warm hit on deleted original MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&orig_b_warm.media()).await;
        assert_eq!(
            read_media_slice(&orig_b_cold, CHUNK_SIZE as u64, 64)
                .await
                .expect_err("Pair cold miss on deleted original MUST fail"),
            MediaError::Io
        );
        wait_session_closed(&orig_b_cold.media()).await;
        assert_eq!(
            read_media_slice(&prev_b_warm, 0, 64)
                .await
                .expect_err("Pair warm hit on derived preview MUST fail when source Item deleted"),
            MediaError::Io
        );
        wait_session_closed(&prev_b_warm.media()).await;
        let pair_prev_b_cold_err = read_session_slice(&prev_b_cold.media(), CHUNK_SIZE as u64, 64)
            .await
            .expect_err("Pair cold miss on derived preview MUST fail when source Item deleted");
        assert!(
            matches!(pair_prev_b_cold_err, MediaError::Io | MediaError::Closed),
            "expected Io or proactive watch Closed on Pair deleted source derived preview, got {pair_prev_b_cold_err:?}"
        );
        wait_session_closed(&prev_b_cold.media()).await;
        assert!(paired_lib.open_media_target(target_b).await.is_err());

        let _ = sel_b.owned_cancel_and_wait().await;
        let close = paired_lib.close().await;
        assert!(
            close.cache_closed && close.client_local_drained,
            "paired_lib close must recycle all FileCache readers cleanly: {close:?}"
        );
        lan_stop.cancel();
        let _ = lan_task.await;
        local_host.close().await.expect("close local host");
        drop(remote_lib);
        drop(remote_owner);
        remote_host.close().await.expect("close remote host");
    }
}

#[tokio::test]
async fn p1_ui_ffi_wiring_end_to_end_contracts() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host_root = tmp.path().join("host-p1");
    let nas_root = tmp.path().join("nas-p1");
    let staging = tmp.path().join("staging");
    let app_cache = tmp.path().join("app-cache");
    let nas_cache = tmp.path().join("nas-cache");
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::create_dir_all(&app_cache).unwrap();
    std::fs::create_dir_all(&nas_cache).unwrap();

    let host = TroveHost::initialize(host_config(host_root))
        .await
        .expect("init host");
    let bare_lib = Library::local(host.files().owner().clone(), WS_P0);
    bare_lib.catalog().initialize().await.expect("init catalog");
    bare_lib
        .view_store()
        .initialize()
        .await
        .expect("init view_store");
    let endpoints = host.listen().expect("listen host");
    let owner = host.files().owner().clone();
    let direct_lib = Library::local(owner.clone(), WS_P0);
    direct_lib
        .catalog()
        .initialize()
        .await
        .expect("catalog initialize");
    direct_lib
        .view_store()
        .initialize()
        .await
        .expect("view_store initialize");

    // Seed 3 Works:
    // - w1 (unrated): 2 images + 1 video (3 content members for B03/B04/B05!)
    // - w2 (unrated): 1 image
    // - w3 (rated 40): 1 video
    let png1 = generate_real_png(32, 32);
    let png2 = generate_real_png(36, 36);
    let png3 = generate_real_png(40, 40);
    let mp4_1 = generate_playable_multichunk_mp4(&staging, "p1-seq1.mp4", 41);
    let mp4_2 = generate_playable_multichunk_mp4(&staging, "p1-seq2.mp4", 42);

    let m_png1 = import_blob(&host, &staging, "w1-img1.png", &png1).await;
    let m_png2 = import_blob(&host, &staging, "w1-img2.png", &png2).await;
    let m_mp4_1 = import_blob(&host, &staging, "w1-vid3.mp4", &mp4_1).await;
    let m_png3 = import_blob(&host, &staging, "w2-img1.png", &png3).await;
    let m_mp4_2 = import_blob(&host, &staging, "w3-vid1.mp4", &mp4_2).await;

    let make_work_mutations =
        |prefix: &str,
         title: &str,
         rating: Option<i64>,
         ts_ms: i64,
         members: Vec<(&str, &Manifest, &str, &str, i64)>| {
            let mut muts = Vec::new();
            let mut work_props = ItemProperties::new();
            work_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("generic-feed"));
            if let Some(r) = rating {
                work_props.insert(RATING100.into(), serde_json::json!(r));
            }
            muts.push(ItemMutation::Create {
                temp_id: format!("{prefix}:work"),
                kind: ItemContentKind::Metadata,
                types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                title: title.into(),
                properties: work_props,
                file: None,
            });
            for (idx, (fname, manifest, mime, kind, ordinal)) in members.into_iter().enumerate() {
                let f_tid = format!("{prefix}:f{idx}");
                let a_tid = format!("{prefix}:a{idx}");
                let pres = serde_json::to_value(PresentationFacts {
                    original_name: Some(fname.into()),
                    ..Default::default()
                })
                .unwrap();
                let mut a_props = ItemProperties::new();
                a_props.insert(MEDIA_KIND.into(), serde_json::json!(kind));
                a_props.insert(MEDIA_MIME.into(), serde_json::json!(mime));
                a_props.insert(MEDIA_ROLE.into(), serde_json::json!("primary"));
                a_props.insert(PAGE_ORDINAL.into(), serde_json::json!(ordinal + 1));
                a_props.insert(
                    TimeField::LatestImport.property().into(),
                    serde_json::json!(ts_ms),
                );
                a_props.insert(
                    TimeField::FirstImport.property().into(),
                    serde_json::json!(ts_ms),
                );
                a_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("generic-feed"));
                muts.push(ItemMutation::Create {
                    temp_id: f_tid.clone(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: fname.into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: mime.into(),
                    }),
                });
                muts.push(ItemMutation::Create {
                    temp_id: a_tid.clone(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: format!("{title} #{ordinal}"),
                    properties: a_props,
                    file: None,
                });
                let mut rel_wa = ItemProperties::new();
                rel_wa.insert(
                    catalog::SOURCE_PROPERTY.into(),
                    serde_json::json!("generic-feed"),
                );
                rel_wa.insert(CONFIRMED_PROPERTY.into(), serde_json::json!(true));
                muts.push(ItemMutation::Link {
                    temp_id: format!("{prefix}:wa{idx}"),
                    parent: ItemRef::Temp(format!("{prefix}:work")),
                    child: ItemRef::Temp(a_tid.clone()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: rel_wa,
                    order: ItemOrderTarget::End,
                });
                let mut rel_af = ItemProperties::new();
                rel_af.insert(
                    catalog::SOURCE_PROPERTY.into(),
                    serde_json::json!("generic-feed"),
                );
                rel_af.insert(CONFIRMED_PROPERTY.into(), serde_json::json!(true));
                rel_af.insert(IS_PREFERRED.into(), serde_json::json!(true));
                rel_af.insert(VARIANT_KEY.into(), serde_json::json!("original"));
                rel_af.insert(PRESENTATION_FACTS.into(), pres);
                muts.push(ItemMutation::Link {
                    temp_id: format!("{prefix}:af{idx}"),
                    parent: ItemRef::Temp(a_tid),
                    child: ItemRef::Temp(f_tid),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: rel_af,
                    order: ItemOrderTarget::End,
                });
            }
            muts
        };

    let c1 = direct_lib
        .apply(
            "p1:seed-w1".into(),
            None,
            make_work_mutations(
                "w1",
                "Work One MultiMedia",
                None,
                IMPORT_TS_MS + 3_000,
                vec![
                    ("w1-img1.png", &m_png1, "image/png", "image", 0),
                    ("w1-img2.png", &m_png2, "image/png", "image", 1),
                    ("w1-vid3.mp4", &m_mp4_1, "video/mp4", "video", 2),
                ],
            ),
        )
        .await
        .expect("seed w1")
        .created_items;
    let w1_id = c1["w1:work"].clone();
    let w1_f0 = c1["w1:f0"].clone();
    let w1_f1 = c1["w1:f1"].clone();
    let w1_f2 = c1["w1:f2"].clone();

    let c2 = direct_lib
        .apply(
            "p1:seed-w2".into(),
            None,
            make_work_mutations(
                "w2",
                "Work Two Image",
                None,
                IMPORT_TS_MS + 2_000,
                vec![("w2-img1.png", &m_png3, "image/png", "image", 0)],
            ),
        )
        .await
        .expect("seed w2")
        .created_items;
    let w2_id = c2["w2:work"].clone();
    let w2_f0 = c2["w2:f0"].clone();

    let c3 = direct_lib
        .apply(
            "p1:seed-w3".into(),
            None,
            make_work_mutations(
                "w3",
                "Work Three Video",
                Some(40),
                IMPORT_TS_MS + 1_000,
                vec![("w3-vid1.mp4", &m_mp4_2, "video/mp4", "video", 0)],
            ),
        )
        .await
        .expect("seed w3")
        .created_items;
    let w3_id = c3["w3:work"].clone();
    let w3_f0 = c3["w3:f0"].clone();

    for fid in [&w1_f0, &w1_f1, &w1_f2, &w2_f0, &w3_f0] {
        owner
            .item_mark_local_ready(direct_lib.space(), fid.clone())
            .await
            .expect("mark file ready");
    }
    warm_search_until_ready(&owner, direct_lib.space(), None)
        .await
        .expect("warm search index");

    // Seed a rogue user-saved view named "similar" with a custom seed to prove built-in
    // canonical alias resolution NEVER lets user copies hijack built-in views!
    let mut rogue_sim_spec = trove_core::library::views::presets::app_builtin_views_with_refs(
        &trove_core::library::views::presets::AppBuiltinMountRefs::default(),
        "hijack-user-seed-9999".into(),
    )
    .into_iter()
    .find(|p| p.id == "similar")
    .unwrap()
    .spec;
    rogue_sim_spec.name = "similar".into();
    let rogue_created = direct_lib
        .view_store()
        .create("p1:rogue-similar".into(), None, rogue_sim_spec, true)
        .await
        .expect("create rogue similar view");
    let rogue_sim_id = rogue_created
        .created_items
        .get(trove_core::library::views::CREATED_VIEW)
        .unwrap()
        .clone();

    // 1. Connect GRANT-ONLY daemon client (management_sock = None) -> verify least-privilege
    //    ViewEditor permissions (`allow_management_actions == false`, `can_publish_mounts == false`)!
    let grant = host
        .grant_file_workspace(WS_P0)
        .expect("grant_file_workspace");
    let daemon_lib = TroveLibrary::connect_daemon(
        endpoints.platform.to_str().unwrap().into(),
        None,
        WS_P0.into(),
        Some(grant),
        app_cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect grant-only daemon library");
    let ui_app =
        TroveUiApp::from_library(daemon_lib.clone(), "mac-p1-node".into(), None).expect("ui_app");

    let status0: serde_json::Value =
        serde_json::from_str(&ui_app.target_status_json().expect("target_status_json")).unwrap();
    assert_eq!(status0["capabilities"]["local_management"], false);
    assert_eq!(status0["capabilities"]["remote_management"], false);

    let editor_unauth = ui_app
        .open_view_editor(None, true)
        .await
        .expect("open_view_editor without mgmt auth");
    let ed_snap0: ViewEditorSnapshot =
        serde_json::from_str(&editor_unauth.snapshot().unwrap().json).unwrap();
    assert!(
        !ed_snap0.permissions.allow_management_actions,
        "ViewEditor MUST deny management actions when management auth is absent"
    );
    assert!(
        !ed_snap0.permissions.can_publish_mounts,
        "ViewEditor MUST deny mount publication when management auth is absent"
    );
    // Trying to bind a management action in an unauthorized ViewEditor MUST be rejected!
    let bad_action_env = editor_unauth
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SetActions {
                actions: vec![trove_core::library::views::ViewActionSpec::new(
                    "subscription.runNow",
                    trove_core::library::views::ActionScope::Row,
                )],
            })
            .unwrap(),
        )
        .await
        .expect("dispatch SetActions");
    let ed_snap1: ViewEditorSnapshot = serde_json::from_str(&bad_action_env.json).unwrap();
    assert!(
        !ed_snap1.validation_errors.is_empty(),
        "management action MUST be rejected by least-privilege ViewEditor permissions"
    );
    editor_unauth.close().await;

    // 2. Canonical built-in alias resolution NEVER gets hijacked by rogue user view!
    let resolved_sim: serde_json::Value = serde_json::from_str(
        &ui_app
            .resolve_view_reference_json("similar".into())
            .await
            .expect("resolve_view_reference_json similar"),
    )
    .unwrap();
    assert_eq!(resolved_sim["view_id"], "similar");
    assert!(resolved_sim.get("persisted_item_id").is_none());
    let resolved_sim_spec: trove_core::library::views::ViewSpec =
        serde_json::from_value(resolved_sim["spec"].clone()).unwrap();
    let canonical_seed = resolved_sim_spec
        .query
        .orders
        .iter()
        .find_map(|o| match &o.kind {
            trove_core::library::views::OrderKind::Random { seed } => Some(seed.clone()),
            _ => None,
        })
        .expect("similar must have random seed");
    assert_eq!(
        canonical_seed,
        trove_ui::driver::CANONICAL_BUILTIN_SIMILAR_SEED,
        "built-in 'similar' MUST use canonical seed, NOT rogue user copy"
    );
    // Explicit UUID still resolves the rogue user view!
    let resolved_rogue: serde_json::Value = serde_json::from_str(
        &ui_app
            .resolve_view_reference_json(rogue_sim_id.clone())
            .await
            .expect("resolve explicit user UUID"),
    )
    .unwrap();
    assert_eq!(resolved_rogue["view_id"], rogue_sim_id);

    // 3. Re-randomize persistence, sibling refresh, sync watermark, read-only gating & playback preservation!
    let ws_store_path = tmp.path().join("p1-workspace.json");
    let coord = ui_app
        .open_coordinator(None, Some(ws_store_path.to_str().unwrap().into()))
        .await
        .expect("open_coordinator");
    let _ = coord.reconcile_panes_json().await.expect("reconcile init");

    let mut conn_states = coord.connection_states_json();
    coord
        .dispatch_connection_json(serde_json::to_string(&ConnectionIntent::Connect).unwrap())
        .await
        .unwrap();
    let _ = wait_json_stream(&mut conn_states, |s: &ConnectionSnapshot| {
        s.phase == ConnectionPhase::Connected
    })
    .await;

    let add_view_tab = |tab_id: &str, view_id: &str| {
        let coord = coord.clone();
        let tab_id = tab_id.to_owned();
        let view_id = view_id.to_owned();
        async move {
            coord
                .dispatch_workspace_json(
                    serde_json::to_string(&WorkspaceIntent::AddViewTab {
                        tab_id,
                        view_id: view_id.clone(),
                        title: view_id,
                        layout: None,
                        select: true,
                    })
                    .unwrap(),
                )
                .await
                .expect("AddViewTab");
            let summary: trove_ui::PaneReconcileSummary =
                serde_json::from_str(&coord.reconcile_panes_json().await.unwrap()).unwrap();
            summary
                .spawned_view_panes
                .into_iter()
                .next()
                .expect("spawned view pane")
        }
    };

    let sim_a_pane = add_view_tab("tab-sim-a", "similar").await;
    let sim_b_pane = add_view_tab("tab-sim-b", "similar").await;
    let mut sim_a_states = coord
        .view_states_json(sim_a_pane.clone())
        .expect("sim_a_states");
    let mut sim_b_states = coord
        .view_states_json(sim_b_pane.clone())
        .expect("sim_b_states");

    // Start a playing coordinator MediaStage pane to prove re-randomize NEVER interrupts playback!
    let bg_target = MediaOpenTarget {
        session_id: "sim-a".into(),
        query_generation: 1,
        row_id: w1_id.clone(),
        title: "w1-vid3.mp4".into(),
        work_id: Some(w1_id.clone()),
        artifact_id: None,
        binding_id: None,
        file_id: w1_f2.clone(),
        expected_hash: m_mp4_1.hash.clone(),
        expected_size: m_mp4_1.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    let bg_pane = open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&bg_target)).await;
    coord
        .dispatch_media_stage_json(
            bg_pane.clone(),
            serde_json::to_string(&MediaStageIntent::OpenTarget { target: bg_target }).unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_media_stage_json(
            bg_pane.clone(),
            serde_json::to_string(&MediaStageIntent::Play).unwrap(),
        )
        .await
        .unwrap();
    let bg_gen_before: u64 = json_u64(
        &serde_json::from_str::<serde_json::Value>(
            &coord.media_stage_snapshot_json(bg_pane.clone()).unwrap(),
        )
        .unwrap()["media_generation"],
    )
    .unwrap();

    // Read-only ceiling blocks re-randomize before emitting any durable write!
    ui_app
        .set_read_only_ceiling(true)
        .await
        .expect("set app read-only ceiling");
    let sim_before_snap: ViewSnapshot =
        serde_json::from_str(&coord.view_snapshot_json(sim_a_pane.clone()).unwrap()).unwrap();
    let sim_random_rule = sim_before_snap
        .random_order_rules
        .first()
        .expect("built-in similar must expose its random order rule")
        .clone();
    let ro_err = coord
        .dispatch_view_json(
            sim_a_pane.clone(),
            serde_json::to_string(&ViewIntent::ReRandomizeRule {
                command_id: "cmd-rerand-blocked".into(),
                rule_key: Some(sim_random_rule.rule_key.clone()),
                scope: None,
                order_index: Some(sim_random_rule.order_index),
                new_seed: None,
                expected_version: None,
            })
            .unwrap(),
        )
        .await
        .expect_err("read-only ceiling must block re-randomize");
    assert!(matches!(ro_err, UiFfiError::PermissionDenied { .. }));
    assert!(
        !coord
            .connection_snapshot_json()
            .unwrap()
            .contains("cmd-rerand-blocked"),
        "read-only blocked re-randomize must NOT record a sync commit"
    );
    ui_app
        .set_read_only_ceiling(false)
        .await
        .expect("lift app read-only ceiling");

    // Now execute real re-randomize!
    coord
        .dispatch_view_json(
            sim_a_pane.clone(),
            serde_json::to_string(&ViewIntent::ReRandomizeRule {
                command_id: "cmd-rerand-live".into(),
                rule_key: Some(sim_random_rule.rule_key),
                scope: None,
                order_index: Some(sim_random_rule.order_index),
                new_seed: Some("live-rerand-seed-1".into()),
                expected_version: None,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch ReRandomizeRule");

    let (_, sim_a_after) = wait_json_stream(&mut sim_a_states, |s: &ViewSnapshot| {
        s.definition_version.is_some()
    })
    .await;
    assert_ne!(
        sim_a_after.view_id, "similar",
        "re-randomized built-in similar must persist a canonical tagged UUID view"
    );
    assert_ne!(
        sim_a_after.view_id, rogue_sim_id,
        "re-randomized built-in similar must NEVER overwrite rogue user view"
    );

    // Sibling view pane `sim_b` MUST automatically receive DefinitionVersionedRefreshed!
    let (_, sim_b_after) = wait_json_stream(&mut sim_b_states, |s: &ViewSnapshot| {
        s.view_id == sim_a_after.view_id && matches!(s.phase, ViewPhase::Ready | ViewPhase::Empty)
    })
    .await;
    assert_eq!(sim_b_after.view_id, sim_a_after.view_id);
    assert_eq!(
        sim_b_after.definition_version,
        sim_a_after.definition_version
    );

    // ConnectionSession MUST automatically track `cmd-rerand-live` as LocalSaved!
    let (_, conn_after_rerand) = wait_json_stream(&mut conn_states, |s: &ConnectionSnapshot| {
        s.sync_commits.contains_key("cmd-rerand-live")
    })
    .await;
    assert!(matches!(
        conn_after_rerand.sync_commits["cmd-rerand-live"].state,
        trove_ui::SyncCommitState::LocalSaved { .. }
    ));

    // Active MediaStage MUST remain Playing at the exact same media_generation (G02)!
    let bg_after: serde_json::Value =
        serde_json::from_str(&coord.media_stage_snapshot_json(bg_pane.clone()).unwrap()).unwrap();
    assert_eq!(json_u64(&bg_after["media_generation"]), Some(bg_gen_before));
    assert_eq!(bg_after["playback_state"]["state"], "playing");
    drop(sim_a_states);
    drop(sim_b_states);

    // Reopening "similar" resolves the persisted re-randomized UUID!
    let resolved_sim_after: serde_json::Value = serde_json::from_str(
        &ui_app
            .resolve_view_reference_json("similar".into())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(resolved_sim_after["view_id"], sim_a_after.view_id);

    // 4. Authoritative rating refilter/resort + Undo across multiple open view panes (A06/F02)!
    let rated_pane = add_view_tab("tab-rated", "rated").await;
    let unrated_pane = add_view_tab("tab-unrated", "recent_imports").await;
    let mut unrated_spec = serde_json::from_value::<trove_core::library::views::ViewSpec>(
        serde_json::from_str::<serde_json::Value>(
            &ui_app
                .resolve_view_reference_json("recent_imports".into())
                .await
                .unwrap(),
        )
        .unwrap()["spec"]
            .clone(),
    )
    .unwrap();
    unrated_spec.name = "Unrated".into();
    unrated_spec.query.predicate = Some(trove_core::library::views::AppPredicate::missing(
        "work.rating100",
    ));
    coord
        .dispatch_view_json(
            unrated_pane.clone(),
            serde_json::to_string(&ViewIntent::ChangeQuery {
                spec: Box::new(unrated_spec),
                query_override: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let mut rated_states = coord
        .view_states_json(rated_pane.clone())
        .expect("rated states");
    let mut unrated_states = coord
        .view_states_json(unrated_pane.clone())
        .expect("unrated states");
    coord
        .dispatch_view_json(
            rated_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_view_json(
            unrated_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let (_, rated_init) = wait_json_stream(&mut rated_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
    })
    .await;
    assert_eq!(rated_init.rows.len(), 1);
    assert_eq!(rated_init.rows[0].work_id.as_deref(), Some(w3_id.as_str()));

    let (_, unrated_init) = wait_json_stream(&mut unrated_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.rows.len() == 2
    })
    .await;
    assert_eq!(unrated_init.rows.len(), 2);

    // Rate w1 = 5 stars (100) via coordinator ActionCenter -> Rust automatically removes w1 from
    // `unrated_pane` AND inserts/sorts w1 to the top of `rated_pane`!
    let mut ac_states = coord.action_center_states_json();
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: "cmd-rate-w1".into(),
                work_id: w1_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 5 },
                active_filter_may_exclude: true,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, ac_rated) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-rate-w1")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let undo_token = ac_rated
        .latest_undo
        .clone()
        .expect("rating must produce undo_token");

    let (_, unrated_after_rate) = wait_json_stream(&mut unrated_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && !s
                .rows
                .iter()
                .any(|r| r.work_id.as_deref() == Some(w1_id.as_str()))
    })
    .await;
    assert_eq!(unrated_after_rate.rows.len(), 1);
    assert_eq!(
        unrated_after_rate.rows[0].work_id.as_deref(),
        Some(w2_id.as_str())
    );

    let (_, rated_after_rate) = wait_json_stream(&mut rated_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && s.rows.len() == 2
            && s.rows[0].work_id.as_deref() == Some(w1_id.as_str())
    })
    .await;
    assert_eq!(
        rated_after_rate.rows[1].work_id.as_deref(),
        Some(w3_id.as_str())
    );

    // Undo rating -> Rust automatically restores w1 to `unrated_pane` and removes from `rated_pane`!
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::DispatchUndo {
                new_command_id: "cmd-undo-w1".into(),
                undo_token,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-undo-w1")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let _ = wait_json_stream(&mut unrated_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && s.rows
                .iter()
                .any(|r| r.work_id.as_deref() == Some(w1_id.as_str()))
    })
    .await;
    let _ = wait_json_stream(&mut rated_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && s.rows.len() == 1
            && s.rows[0].work_id.as_deref() == Some(w3_id.as_str())
    })
    .await;
    drop(rated_states);
    drop(unrated_states);

    // 5. Offline write sync watermarks, ReconcileCommand settlement, remote confirmation & E01 dual-target!
    let nas_host = TroveHost::initialize(host_config(nas_root))
        .await
        .expect("init nas host");
    let nas_endpoints = nas_host.listen().expect("listen nas host");
    let nas_grant = nas_host
        .grant_file_workspace(WS_P0)
        .expect("nas grant_file_workspace");
    let nas_lib = TroveLibrary::connect_daemon(
        nas_endpoints.platform.to_str().unwrap().into(),
        None,
        WS_P0.into(),
        Some(nas_grant),
        nas_cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect nas library");

    let status_paired: serde_json::Value = serde_json::from_str(
        &ui_app
            .attach_remote_sync_library("nas-peer-1".into(), nas_lib.clone())
            .await
            .expect("attach_remote_sync_library"),
    )
    .unwrap();
    assert_eq!(status_paired["remote_sync_configured"], true);
    assert_eq!(status_paired["remote_sync_node_id"], "nas-peer-1");

    // Local rating while remote_sync_configured == true MUST start as `PendingSync` (NEVER RemoteConfirmed!).
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: "cmd-rate-pending-sync".into(),
                work_id: w2_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 3 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-rate-pending-sync")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let (_, conn_pending) = wait_json_stream(&mut conn_states, |s: &ConnectionSnapshot| {
        s.sync_commits.contains_key("cmd-rate-pending-sync")
    })
    .await;
    assert!(
        matches!(
            conn_pending.sync_commits["cmd-rate-pending-sync"].state,
            trove_ui::SyncCommitState::PendingSync { .. }
        ),
        "commit with remote sync configured must start in PendingSync, got {:?}",
        conn_pending.sync_commits["cmd-rate-pending-sync"].state
    );

    // Self-confirmation against the local backing library MUST be rejected!
    let self_confirm_err = coord
        .connection_poll_remote_library_watermarks("mac-p1-node".into(), daemon_lib.clone())
        .await
        .expect_err("local node MUST NOT self-confirm remote sync watermarks");
    assert!(matches!(
        self_confirm_err,
        UiFfiError::FailedPrecondition { .. }
    ));

    // ReconcileCommand on reconnect MUST check real settlement cleanly!
    coord
        .dispatch_connection_json(
            serde_json::to_string(&ConnectionIntent::TrackInFlightCommand {
                command_id: "cmd-rate-pending-sync".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_connection_json(
            serde_json::to_string(&ConnectionIntent::Disconnect {
                reason: "transient network blip".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_connection_json(serde_json::to_string(&ConnectionIntent::BeginReconnect).unwrap())
        .await
        .unwrap();
    let (_, conn_reconciled) = wait_json_stream(&mut conn_states, |s: &ConnectionSnapshot| {
        s.phase == ConnectionPhase::Connected && s.reconciling_commands.is_empty()
    })
    .await;
    assert!(conn_reconciled.reconciling_commands.is_empty());
    drop(conn_states);

    // E01 dual-target resilience: detaching/disconnecting remote peer MUST NOT disrupt local rating!
    let status_detached: serde_json::Value = serde_json::from_str(
        &ui_app
            .detach_remote_sync_library()
            .await
            .expect("detach_remote_sync_library"),
    )
    .unwrap();
    assert_eq!(status_detached["remote_sync_configured"], false);
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: "cmd-rate-offline-local".into(),
                work_id: w2_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: Some(60),
                input: WorkRatingInput::Stars { stars: 4 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-rate-offline-local")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    drop(ac_states);
    let _ = nas_lib.close().await;
    nas_host.close().await.expect("close nas host");

    // 6. Continuous Rust media sequences + automatic cross-page continuation + Image->Video workspace handoff (B03/B04/B05)!
    let seq_view_pane = add_view_tab("tab-seq", "recent_imports").await;
    let mut seq_view_states = coord
        .view_states_json(seq_view_pane.clone())
        .expect("seq_view_states");
    coord
        .dispatch_view_json(
            seq_view_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, seq_view_snap) = wait_json_stream(&mut seq_view_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.rows.len() == 3
    })
    .await;
    drop(seq_view_states);

    let ws_before_split: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let seq_tab_id = ws_before_split.active_tab_id.clone();
    coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: seq_tab_id,
                pane_id: seq_view_pane.clone(),
                media: MediaPaneBinding {
                    title: "w1-img1.png".into(),
                    row_id: w1_id.clone(),
                    work_id: Some(w1_id.clone()),
                    artifact_id: None,
                    binding_id: None,
                    file_id: w1_f0.clone(),
                    expected_hash: m_png1.hash.clone(),
                    expected_size: m_png1.size,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Image,
                },
            })
            .unwrap(),
        )
        .await
        .expect("split media pane via DoubleClickMedia");
    let media_pane_id = serde_json::from_str::<trove_ui::PaneReconcileSummary>(
        &coord.reconcile_panes_json().await.unwrap(),
    )
    .unwrap()
    .spawned_media_panes
    .into_iter()
    .next()
    .expect("DoubleClickMedia must spawn a media pane");
    let split_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let tab_id = split_ws.active_tab_id.clone();

    let recent_spec: trove_core::library::views::ViewSpec = serde_json::from_value(
        serde_json::from_str::<serde_json::Value>(
            &ui_app
                .resolve_view_reference_json("recent_imports".into())
                .await
                .unwrap(),
        )
        .unwrap()["spec"]
            .clone(),
    )
    .unwrap();
    let source = trove_ui::MediaSequenceSource::View {
        view_id: "recent_imports".into(),
        spec: Box::new(recent_spec),
        scope: trove_core::library::ItemQueryScope::All,
        read_version: None,
        batch_member_ids: Vec::new(),
    };
    let mut stage_states = coord
        .media_stage_states_json(media_pane_id.clone())
        .expect("stage_states");
    let mut ws_states = coord.workspace_states_json();
    coord
        .media_stage_open_sequence_json(
            media_pane_id.clone(),
            seq_view_snap.session_id.clone(),
            seq_view_snap.generation,
            serde_json::to_string(&source).unwrap(),
            Some(w1_id.clone()),
            Some(0),
            None,
            Some(2),
        )
        .await
        .expect("media_stage_open_sequence_json");
    let (_, stage0): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["current_target"]["file_id"] == w1_f0
        })
        .await;
    assert_eq!(stage0["current_target"]["media_kind"], "image");
    assert_eq!(stage0["has_next_page"], true);

    // Step Right -> w1 member 1 (Image 2)
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: stage0["open_id"].as_str().unwrap().to_owned(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, s1): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["current_target"]["file_id"] == w1_f1
        })
        .await;
    assert_eq!(s1["current_target"]["media_kind"], "image");
    ack_coordinator_media_pending(&coord, &media_pane_id).await;

    // Step Right -> w1 member 2 (Video 1) — Image -> Video transition!
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: stage0["open_id"].as_str().unwrap().to_owned(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, s2): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["current_target"]["file_id"] == w1_f2
        })
        .await;
    assert_eq!(s2["current_target"]["media_kind"], "video");
    let video_gen = json_u64(&s2["media_generation"]).unwrap();
    ack_coordinator_media_pending(&coord, &media_pane_id).await;

    // Observe position 01:23 (83_000 ms), pause -> live coordinator bridge updates WorkspaceSnapshot!
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::ObservePosition {
                media_generation: video_gen,
                position_ms: 83_000,
                duration_ms: Some(120_000),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::Pause).unwrap(),
        )
        .await
        .unwrap();
    let (_, ws_paused) = wait_json_stream(&mut ws_states, |snap: &WorkspaceSnapshot| {
        snap.tabs
            .get(&tab_id)
            .and_then(|t| t.root.find_pane(&media_pane_id))
            .and_then(|p| p.as_media())
            .is_some_and(|m| m.media_kind() == MediaItemKind::Video && m.position_ms == 83_000)
    })
    .await;
    assert_eq!(
        ws_paused.tabs[&tab_id]
            .root
            .find_pane(&media_pane_id)
            .unwrap()
            .as_media()
            .unwrap()
            .position_ms,
        83_000
    );
    let persisted_ws_json = serde_json::to_string(&ws_paused.view).unwrap();
    drop(ws_states);

    // Step Right -> w2 member 0 (still on page 1)
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: stage0["open_id"].as_str().unwrap().to_owned(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
        v["current_target"]["file_id"] == w2_f0
    })
    .await;
    ack_coordinator_media_pending(&coord, &media_pane_id).await;

    // Step Right across PAGE 1 -> PAGE 2 boundary -> Rust `bridge_task` automatically
    // fulfills `SequenceBoundaryRequested` and advances seamlessly onto `w3_f0`!
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: stage0["open_id"].as_str().unwrap().to_owned(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, s4): (_, serde_json::Value) =
        wait_json_stream(&mut stage_states, |v: &serde_json::Value| {
            v["current_target"]["file_id"] == w3_f0
        })
        .await;
    assert_eq!(s4["current_target"]["work_id"], w3_id);
    assert_eq!(s4["has_next_page"], false);
    drop(stage_states);
    let coord_close = close_coordinator_with_acks(&coord).await;
    assert!(coord_close.clean, "coord close: {coord_close:?}");

    // Verify re-opening coordinator from persisted JSON restores pause position 01:23 (83_000 ms) paused!
    let restored_coord = ui_app
        .open_coordinator(Some(persisted_ws_json), None)
        .await
        .expect("reopen persisted coordinator");
    let _ = restored_coord.reconcile_panes_json().await.unwrap();
    let restored_ws_snap: WorkspaceSnapshot =
        serde_json::from_str(&restored_coord.workspace_snapshot_json().unwrap()).unwrap();
    let restored_media_pane = restored_ws_snap.tabs[&tab_id]
        .root
        .find_pane(&media_pane_id)
        .unwrap()
        .as_media()
        .unwrap();
    assert_eq!(restored_media_pane.position_ms, 83_000);
    assert!(!restored_media_pane.is_playing);

    // 7. D06 Batch view highlights & pending_sync + Live TroveUiPortableManagement!
    restored_coord
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::AddViewTab {
                tab_id: "tab-d06-ctx".into(),
                view_id: "batch:run-batch-42".into(),
                title: "Batch 42".into(),
                layout: None,
                select: true,
            })
            .unwrap(),
        )
        .await
        .expect("AddViewTab batch");
    let d06_pane = serde_json::from_str::<trove_ui::PaneReconcileSummary>(
        &restored_coord.reconcile_panes_json().await.unwrap(),
    )
    .unwrap()
    .spawned_view_panes
    .into_iter()
    .next()
    .expect("spawned batch pane");
    let mut d06_states = restored_coord
        .view_states_json(d06_pane.clone())
        .expect("d06 states");
    restored_coord
        .open_batch_view_in_pane(
            d06_pane.clone(),
            "run-batch-42".into(),
            vec![w1_id.clone()],
            vec![w1_f1.clone()],
            vec!["pending-sync-file-1".into()],
        )
        .await
        .expect("open_batch_view_in_pane");
    let (_, d06_snap) = wait_json_stream(&mut d06_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    assert_eq!(d06_snap.rows.len(), 1);
    assert_eq!(d06_snap.rows[0].highlighted_member_ids, vec![w1_f1.clone()]);
    let batch_ctx = d06_snap.batch_context.as_ref().expect("batch_context");
    assert!(batch_ctx.has_pending_sync);
    assert_eq!(batch_ctx.pending_sync_file_ids, vec!["pending-sync-file-1"]);
    drop(d06_states);

    // Management authorization elevates newly opened ViewEditor permissions cleanly!
    ui_app
        .set_management_authorization(true, false, Some("mac-p1-node".into()))
        .await
        .expect("set_management_authorization");

    // Editor opened AFTER management authorization now receives `allow_management_actions: true`!
    let editor_auth = ui_app
        .open_view_editor(None, true)
        .await
        .expect("open_view_editor with mgmt auth");
    let ed_auth_snap: ViewEditorSnapshot =
        serde_json::from_str(&editor_auth.snapshot().unwrap().json).unwrap();
    assert!(ed_auth_snap.permissions.allow_management_actions);
    assert!(ed_auth_snap.permissions.can_publish_mounts);
    editor_auth.close().await;

    // Exercise live `TroveUiPortableManagement` subscription draft, run_now (defer), and resume_job!
    let sub_draft = trove_core::library::catalog::SubscriptionDraft {
        kind: trove_core::library::catalog::SubscriptionKind::PublicIdentity,
        title: "P1 Test Subscription".into(),
        external_id: trove_core::library::catalog::ExternalId {
            namespace: "generic-feed".into(),
            value: "creator-42".into(),
        },
        source_provider: "generic-feed".into(),
        config: trove_core::library::catalog::SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: Default::default(),
            route_policy: trove_core::library::catalog::SubscriptionRoute::Inherit,
            execution_node_id: owner.identity().to_owned(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
        },
    };
    let seeded_sub = direct_lib
        .catalog()
        .ensure_subscription("cmd-seed-sub-p1".into(), sub_draft.clone())
        .await
        .expect("seed subscription in catalog");

    let mgmt = ui_app
        .open_portable_management_unix(endpoints.management.to_str().unwrap().into(), WS_P0.into())
        .expect("open_portable_management_unix");
    let mut mgmt_states = mgmt.states_json();
    mgmt.dispatch_subscriptions_json(
        serde_json::to_string(&trove_ui::SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
    )
    .await
    .expect("LoadProviderGroups");
    let _ = wait_json_stream(&mut mgmt_states, |v: &serde_json::Value| {
        v["subscriptions"]["groups"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|g| g["provider_id"] == "generic-feed"))
    })
    .await;
    mgmt.dispatch_subscriptions_json(
        serde_json::to_string(&trove_ui::SubscriptionOpsIntent::LoadGroupPage {
            provider_id: "generic-feed".into(),
            reset: true,
        })
        .unwrap(),
    )
    .await
    .expect("LoadGroupPage");
    let (_, mgmt_sub_snap): (_, serde_json::Value) =
        wait_json_stream(&mut mgmt_states, |v: &serde_json::Value| {
            v["subscriptions"]["groups"]
                .as_array()
                .is_some_and(|groups| {
                    groups.iter().any(|g| {
                        g["provider_id"] == "generic-feed"
                            && g["entries"].as_array().is_some_and(|e| !e.is_empty())
                    })
                })
        })
        .await;
    let group_entry = &mgmt_sub_snap["subscriptions"]["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["provider_id"] == "generic-feed")
        .unwrap()["entries"][0];
    let sub_id = group_entry["subscription_id"].as_str().unwrap().to_owned();
    assert_eq!(sub_id, seeded_sub.item_id);
    let sub_rev = json_u64(&group_entry["revision"]).unwrap();

    // Stage unsaved draft edit -> verify `draft_dirty == true`, then discard -> `draft_dirty == false` (F04)!
    let mut edited_draft = sub_draft;
    edited_draft.title = "Edited Unsaved Title".into();
    let draft_json = mgmt
        .dispatch_subscriptions_json(
            serde_json::to_string(&trove_ui::SubscriptionOpsIntent::EditSubscriptionDraft {
                subscription_id: sub_id.clone(),
                draft: Box::new(edited_draft),
            })
            .unwrap(),
        )
        .await
        .expect("EditSubscriptionDraft");
    let draft_snap: serde_json::Value = serde_json::from_str(&draft_json).unwrap();
    let draft_entry = &draft_snap["subscriptions"]["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["provider_id"] == "generic-feed")
        .unwrap()["entries"][0];
    assert_eq!(draft_entry["draft_dirty"], true);

    let discarded_json = mgmt
        .dispatch_subscriptions_json(
            serde_json::to_string(&trove_ui::SubscriptionOpsIntent::DiscardSubscriptionDraft {
                subscription_id: sub_id.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("DiscardSubscriptionDraft");
    let discarded_snap: serde_json::Value = serde_json::from_str(&discarded_json).unwrap();
    let discarded_entry = &discarded_snap["subscriptions"]["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["provider_id"] == "generic-feed")
        .unwrap()["entries"][0];
    assert_eq!(discarded_entry["draft_dirty"], false);

    // Trigger `RunNow` with `defer: true` (`enqueue_if_busy`, C02)!
    let _ = mgmt
        .dispatch_subscriptions_json(
            serde_json::to_string(&trove_ui::SubscriptionOpsIntent::RunNow {
                request_id: "req-run-now-1".into(),
                subscription_id: sub_id,
                expected_revision: sub_rev,
                defer: true,
            })
            .unwrap(),
        )
        .await
        .expect("RunNow with defer=true");

    // Verify `resume_job` routes through `TroveUiApp` -> `TroveUiPortableManagement` -> `ManagementBackend::resume_job`!
    let _ = ui_app
        .resume_job("nonexistent-job-check".into())
        .await
        .expect("ui_app.resume_job dispatches cleanly");
    drop(mgmt_states);

    let mgmt_close = mgmt.close().await;
    assert!(mgmt_close.clean, "mgmt close: {mgmt_close:?}");
    let restored_coord_close = close_coordinator_with_acks(&restored_coord).await;
    assert!(
        restored_coord_close.clean,
        "restored_coord close: {restored_coord_close:?}"
    );
    let app_close = ui_app.close().await;
    assert!(app_close.clean, "ui_app close: {app_close:?}");
    let lib_close = daemon_lib.close().await;
    assert_eq!(lib_close.first_error, None);
    drop(direct_lib);
    drop(owner);
    host.close().await.expect("close host");
}

#[tokio::test]
async fn p0_local_pairing_revocation_blocks_ui_catalog_writes_and_paired_management() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let remote_root = tmp.path().join("remote-host");
    let local_root = tmp.path().join("local-host");
    let staging = tmp.path().join("staging");
    let paired_cache = tmp.path().join("paired-cache");
    let local_cache = tmp.path().join("local-cache");
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::create_dir_all(&paired_cache).unwrap();
    std::fs::create_dir_all(&local_cache).unwrap();

    // 1. Remote HTTPS host serving ItemSpace + Search + ViewQuery + ManagementService.
    let remote_host = TroveHost::initialize(host_config(remote_root))
        .await
        .expect("init remote host");
    let remote_owner = remote_host.files().owner().clone();
    let remote_lib = Library::local(remote_owner.clone(), WS_P0);
    remote_lib
        .catalog()
        .initialize()
        .await
        .expect("remote catalog init");
    remote_lib
        .view_store()
        .initialize()
        .await
        .expect("remote view_store init");

    let png_bytes = generate_real_png(32, 32);
    let png_manifest = import_blob(&remote_host, &staging, "paired-work.png", &png_bytes).await;
    let mut work_props = ItemProperties::new();
    work_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("generic-feed"));
    let mut art_props = ItemProperties::new();
    art_props.insert(MEDIA_KIND.into(), serde_json::json!("image"));
    art_props.insert(MEDIA_MIME.into(), serde_json::json!("image/png"));
    art_props.insert(MEDIA_ROLE.into(), serde_json::json!("primary"));
    art_props.insert(PAGE_ORDINAL.into(), serde_json::json!(1));
    art_props.insert(
        TimeField::LatestImport.property().into(),
        serde_json::json!(IMPORT_TS_MS),
    );
    art_props.insert(
        TimeField::FirstImport.property().into(),
        serde_json::json!(IMPORT_TS_MS),
    );
    art_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("generic-feed"));
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some("paired-work.png".into()),
        ..Default::default()
    })
    .unwrap();
    let mut rel_wa = ItemProperties::new();
    rel_wa.insert(
        catalog::SOURCE_PROPERTY.into(),
        serde_json::json!("generic-feed"),
    );
    rel_wa.insert(CONFIRMED_PROPERTY.into(), serde_json::json!(true));
    let mut rel_af = ItemProperties::new();
    rel_af.insert(
        catalog::SOURCE_PROPERTY.into(),
        serde_json::json!("generic-feed"),
    );
    rel_af.insert(CONFIRMED_PROPERTY.into(), serde_json::json!(true));
    rel_af.insert(IS_PREFERRED.into(), serde_json::json!(true));
    rel_af.insert(VARIANT_KEY.into(), serde_json::json!("original"));
    rel_af.insert(PRESENTATION_FACTS.into(), pres);
    let seeded = remote_lib
        .apply(
            "seed:paired-work".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Paired Revocation Work".into(),
                    properties: work_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Primary Artifact".into(),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f1".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "paired-work.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: png_manifest.hash.clone(),
                        size: png_manifest.size,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa1".into(),
                    parent: ItemRef::Temp("w1".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    child: ItemRef::Temp("a1".into()),
                    types: Vec::new(),
                    name: String::new(),
                    properties: rel_wa,
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af1".into(),
                    parent: ItemRef::Temp("a1".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    child: ItemRef::Temp("f1".into()),
                    types: Vec::new(),
                    name: String::new(),
                    properties: rel_af,
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("seed paired work");
    let work_id = seeded.created_items["w1"].clone();

    let sub_draft = trove_core::library::catalog::SubscriptionDraft {
        kind: trove_core::library::catalog::SubscriptionKind::PublicIdentity,
        title: "Paired Remote Sub".into(),
        external_id: trove_core::library::catalog::ExternalId {
            namespace: "generic-feed".into(),
            value: "remote-creator".into(),
        },
        source_provider: "generic-feed".into(),
        config: trove_core::library::catalog::SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: Default::default(),
            route_policy: trove_core::library::catalog::SubscriptionRoute::Inherit,
            execution_node_id: remote_owner.identity().to_owned(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
        },
    };
    let _ = remote_lib
        .catalog()
        .ensure_subscription("cmd-seed-remote-sub".into(), sub_draft)
        .await
        .expect("seed remote sub");

    let cert =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed cert");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let bearer_token = "a".repeat(64);
    let mgmt_token = "m".repeat(64);
    let expected_mgmt = mgmt_token.clone();

    let lan =
        weft_core::lan::LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), &bearer_token)
            .expect("LanConfig");
    let lan = remote_host
        .files()
        .with_lan_files(lan, "trove", WS_P0)
        .expect("attach LAN files");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS listener");
    let remote_url = format!(
        "https://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    );
    let lan_stop = weft_core::CancellationToken::new();
    let lan_stop_task = lan_stop.clone();

    let platform_router = trove_host::platform_router_for_workspace(
        remote_owner.clone(),
        WS_P0,
        Arc::new(|_| Ok(())),
    );
    let mgmt_rpc = Arc::new(trove_management::rpc::Rpc::new(
        remote_host.management(),
        Arc::new(move |cx| {
            if cx
                .header("x-trove-management")
                .and_then(|v| v.to_str().ok())
                == Some(expected_mgmt.as_str())
            {
                Ok(())
            } else {
                Err(weft_core::ConnectError::permission_denied(
                    "management token required",
                ))
            }
        }),
    ));
    use trove_management::api::ManagementServiceExt;
    let combined_router = mgmt_rpc.register(platform_router);
    let lan_service = weft_core::rpc::configured_service(combined_router);
    let lan_task = tokio::spawn(async move {
        let _ = weft_core::lan::serve_lan_service(listener, lan_service, lan_stop_task, lan).await;
    });

    // 2. Local daemon host registering pairing `pair-ui-mgmt` pointing to `remote_url`.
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
            pairing_id: "pair-ui-mgmt".into(),
            base_url: remote_url.clone(),
            trusted_cert_pem: cert_pem.clone(),
            bearer_token: bearer_token.clone(),
            enabled: true,
            ssh_loopback: false,
            ..Default::default()
        })
        .await
        .expect("register enabled local pairing");

    // 3. Connect paired TroveLibrary + local TroveLibrary, open UI sessions + paired Management.
    let paired_lib = TroveLibrary::connect_daemon(
        local_endpoints.platform.to_str().unwrap().into(),
        Some(local_endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        None,
        paired_cache.to_str().unwrap().into(),
        LibraryLocation::Pair {
            pairing_id: "pair-ui-mgmt".into(),
        },
    )
    .await
    .expect("connect paired daemon library");
    let local_grant = local_host.grant_file_workspace(WS_P0).expect("local grant");
    let local_lib = TroveLibrary::connect_daemon(
        local_endpoints.platform.to_str().unwrap().into(),
        Some(local_endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        Some(local_grant),
        local_cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect local daemon library");

    let paired_app = TroveUiApp::from_library(paired_lib.clone(), "mac-paired".into(), None)
        .expect("paired TroveUiApp");
    let local_app = TroveUiApp::from_library(local_lib.clone(), "mac-local".into(), None)
        .expect("local TroveUiApp");

    // Baseline checks while pairing is enabled: view query, list_views, and paired management work!
    let _ = paired_app
        .list_views_json()
        .await
        .expect("list_views_json while paired");
    let coord = paired_app
        .open_coordinator(None, None)
        .await
        .expect("open_coordinator while paired");
    let _ = coord.reconcile_panes_json().await.expect("reconcile panes");
    let ws_init: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let PaneNode::Leaf(Pane {
        pane_id: view_pane_id,
        ..
    }) = &ws_init.tabs["recent_imports"].root
    else {
        panic!("expected recent_imports view pane");
    };
    let mut view_states = coord
        .view_states_json(view_pane_id.clone())
        .expect("view_states_json");
    coord
        .dispatch_view_json(
            view_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, initial_view) = wait_json_stream(&mut view_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    assert_eq!(initial_view.rows.len(), 1);

    let mut ac_states = coord.action_center_states_json();
    let mut insp_states = coord
        .inspector_states_json(view_pane_id.clone())
        .expect("inspector_states_json");
    let editor = paired_app
        .open_view_editor(None, false)
        .await
        .expect("open_view_editor while paired");
    let mut editor_states = editor.states();

    let paired_mgmt = local_app
        .open_portable_management_paired_library(
            "nas-exec".into(),
            paired_lib.clone(),
            mgmt_token.clone(),
            WS_P0.into(),
        )
        .await
        .expect("open_portable_management_paired_library while paired");
    assert_eq!(paired_mgmt.transport_kind(), "https_connect");
    let mut mgmt_states = paired_mgmt.states_json();
    paired_mgmt
        .dispatch_subscriptions_json(
            serde_json::to_string(&trove_ui::SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
        )
        .await
        .expect("LoadProviderGroups while paired");
    let _ = wait_json_stream(&mut mgmt_states, |v: &serde_json::Value| {
        v["subscriptions"]["groups"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|g| g["provider_id"] == "generic-feed"))
    })
    .await;
    drop(mgmt_states);

    // 4. DISABLE the local pairing on `local_host` while remote bearer_token + mgmt_token remain 100% valid!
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
            pairing_id: "pair-ui-mgmt".into(),
            base_url: remote_url,
            trusted_cert_pem: cert_pem,
            bearer_token,
            enabled: false,
            ssh_loopback: false,
            ..Default::default()
        })
        .await
        .expect("disable local pairing");

    // 5. Reverse-case proofs: EVERY single library, UI, write, and paired management path MUST fail closed!
    assert_eq!(
        paired_lib
            .refresh()
            .await
            .expect_err("TroveLibrary::refresh must fail closed when local pairing is disabled"),
        LibraryError::PermissionDenied
    );
    assert!(matches!(
        paired_app.list_views_json().await,
        Err(UiFfiError::PermissionDenied { .. })
    ));
    assert!(matches!(
        paired_app.search_readiness_json().await,
        Err(UiFfiError::PermissionDenied { .. })
    ));
    assert!(matches!(
        paired_app
            .resolve_view_reference_json("recent_imports".into())
            .await,
        Err(UiFfiError::PermissionDenied { .. })
    ));

    // Already-open coordinator view pane refresh MUST fail closed with ViewPhase::PermissionDenied AND drop retained rows!
    coord
        .dispatch_view_json(
            view_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, revoked_view) = wait_json_stream(&mut view_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::PermissionDenied
    })
    .await;
    assert_eq!(revoked_view.phase, ViewPhase::PermissionDenied);
    assert!(
        revoked_view.rows.is_empty(),
        "ViewPhase::PermissionDenied must scrub retained rows on pairing revocation"
    );

    // Already-open coordinator Inspector MUST fail closed with PermissionDenied!
    coord
        .dispatch_inspector_json(
            view_pane_id.clone(),
            serde_json::to_string(&InspectorIntent::Select {
                target: InspectorTarget {
                    row_id: work_id.clone(),
                    item_id: Some(work_id.clone()),
                    work_id: Some(work_id.clone()),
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
        .unwrap();
    let (_, revoked_insp) = wait_json_stream(&mut insp_states, |s: &InspectorSnapshot| {
        s.phase == InspectorPhase::PermissionDenied
    })
    .await;
    assert_eq!(revoked_insp.phase, InspectorPhase::PermissionDenied);
    assert!(!revoked_insp.can_preview);
    assert!(!revoked_insp.can_rate);

    // Already-open coordinator ActionCenter rating write MUST fail closed AND NOT mutate remote work!
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: "cmd-rate-after-revoke".into(),
                work_id: work_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 5 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, revoked_ac) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-rate-after-revoke")
            .is_some_and(|c| matches!(c.status, CommandStatus::Failed { .. }))
    })
    .await;
    match &revoked_ac.commands["cmd-rate-after-revoke"].status {
        CommandStatus::Failed { error } => {
            assert_eq!(error.code, trove_ui::UiErrorCode::PermissionDenied)
        }
        other => panic!("expected CommandStatus::Failed(PermissionDenied), got {other:?}"),
    }
    let remote_work_after = remote_lib
        .get(work_id.clone())
        .await
        .expect("get remote work");
    assert!(
        !remote_work_after.properties.contains_key(RATING100),
        "revoked pairing rating MUST NOT mutate remote work!"
    );

    // Already-open TroveUiViewEditor Save MUST fail closed AND NOT persist any view!
    let views_before = remote_lib
        .view_store()
        .list(String::new(), 128)
        .await
        .unwrap()
        .entries
        .len();
    editor
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::Save {
                command_id: "cmd-save-after-revoke".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (_, revoked_editor) = wait_envelope(&mut editor_states, |s: &ViewEditorSnapshot| {
        matches!(s.phase, ViewEditorPhase::Error { .. })
    })
    .await;
    match revoked_editor.phase {
        ViewEditorPhase::Error { error } => {
            assert_eq!(error.code, trove_ui::UiErrorCode::PermissionDenied)
        }
        other => panic!("expected ViewEditorPhase::Error(PermissionDenied), got {other:?}"),
    }
    assert_eq!(
        remote_lib
            .view_store()
            .list(String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        views_before,
        "revoked pairing view save MUST NOT persist in remote ViewStore!"
    );

    // Already-open paired TroveUiPortableManagement RPC AND new open_portable_management_paired_library MUST fail closed!
    assert!(matches!(
        paired_mgmt
            .dispatch_subscriptions_json(
                serde_json::to_string(&trove_ui::SubscriptionOpsIntent::LoadProviderGroups)
                    .unwrap(),
            )
            .await,
        Err(UiFfiError::PermissionDenied { .. })
    ));
    assert!(matches!(
        paired_mgmt
            .dispatch_activity_json(
                serde_json::to_string(&trove_ui::ActivityIntent::ResumeJob {
                    run_command_id: "job-after-revoke".into(),
                })
                .unwrap(),
            )
            .await,
        Err(UiFfiError::PermissionDenied { .. })
    ));
    assert!(matches!(
        local_app
            .open_portable_management_paired_library(
                "nas-exec-2".into(),
                paired_lib.clone(),
                mgmt_token,
                WS_P0.into(),
            )
            .await,
        Err(UiFfiError::PermissionDenied { .. })
    ));

    drop(view_states);
    drop(ac_states);
    drop(insp_states);
    drop(editor_states);
    let _ = close_coordinator_with_acks(&coord).await;
    let _ = paired_mgmt.close().await;
    let _ = local_app.close().await;
    let _ = paired_app.close().await;
    let _ = local_lib.close().await;
    let _ = paired_lib.close().await;
    lan_stop.cancel();
    let _ = lan_task.await;
    local_host.close().await.expect("close local host");
    drop(remote_lib);
    drop(remote_owner);
    remote_host.close().await.expect("close remote host");
}

#[tokio::test]
async fn p0_read_only_and_live_revoked_view_editor_cannot_persist_writes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host_root = tmp.path().join("host-ro-ed");
    let app_cache = tmp.path().join("cache-ro-ed");
    std::fs::create_dir_all(&app_cache).unwrap();

    let host = TroveHost::initialize(host_config(host_root))
        .await
        .expect("init host");
    let bare_lib = Library::local(host.files().owner().clone(), WS_P0);
    bare_lib.catalog().initialize().await.expect("init catalog");
    bare_lib
        .view_store()
        .initialize()
        .await
        .expect("init view_store");
    let endpoints = host.listen().expect("listen host");
    let owner = host.files().owner().clone();
    let direct_lib = Library::local(owner.clone(), WS_P0);
    direct_lib.catalog().initialize().await.unwrap();
    direct_lib.view_store().initialize().await.unwrap();

    let grant = host.grant_file_workspace(WS_P0).unwrap();
    let daemon_lib = TroveLibrary::connect_daemon(
        endpoints.platform.to_str().unwrap().into(),
        Some(endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        Some(grant),
        app_cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect daemon_lib");
    let ui_app =
        TroveUiApp::from_library(daemon_lib.clone(), "mac-ed".into(), None).expect("TroveUiApp");

    let initial_view_count = direct_lib
        .view_store()
        .list(String::new(), 128)
        .await
        .unwrap()
        .entries
        .len();

    // 1. Open subscriptions view editor while fully writable + management authorized
    //    (carries canonical management actions like `subscription.runNow`).
    let editor_live = ui_app
        .open_view_editor(Some("subscriptions".into()), true)
        .await
        .expect("open_view_editor writable");
    let mut live_facts = editor_live.facts();
    let initial_live_snap: ViewEditorSnapshot =
        serde_json::from_str(&editor_live.snapshot().unwrap().json).unwrap();
    assert!(initial_live_snap.permissions.can_write_views);
    assert!(initial_live_snap.permissions.allow_management_actions);
    assert!(
        initial_live_snap.validation_errors.is_empty(),
        "authorized subscriptions editor should start valid: {:?}",
        initial_live_snap.validation_errors
    );

    // 2. Revoke view write authorization while `editor_live` is ALREADY OPEN!
    ui_app
        .set_write_authorization(false)
        .await
        .expect("set_write_authorization(false)");
    let live_snap_after_no_write: ViewEditorSnapshot =
        serde_json::from_str(&editor_live.snapshot().unwrap().json).unwrap();
    assert!(
        !live_snap_after_no_write.permissions.can_write_views,
        "already-open editor MUST immediately receive revoked can_write_views"
    );

    // Attempt to escalate via `dispatch_json(SetPermissions)` MUST be clamped by AppCoordinator!
    editor_live
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SetPermissions {
                permissions: trove_ui::EditorPermissions::full_local(),
            })
            .unwrap(),
        )
        .await
        .expect("dispatch clamped SetPermissions");
    let live_snap_after_forge: ViewEditorSnapshot =
        serde_json::from_str(&editor_live.snapshot().unwrap().json).unwrap();
    assert!(
        !live_snap_after_forge.permissions.can_write_views,
        "direct SetPermissions MUST NOT escalate above live AppCoordinator policy"
    );

    // Both Save and SaveAs on `editor_live` MUST be blocked and persist ZERO views!
    editor_live
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::Save {
                command_id: "cmd-blocked-save-1".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let f1 = tokio::time::timeout(DEADLINE, live_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f1.kind, "validation_blocked");

    editor_live
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Escaped SaveAs 1".into(),
                command_id: Some("cmd-blocked-save-as-1".into()),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let f2 = tokio::time::timeout(DEADLINE, live_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f2.kind, "validation_blocked");
    assert_eq!(
        direct_lib
            .view_store()
            .list(String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        initial_view_count
    );

    // 3. Newly opened editor while read-only ALSO blocks SaveAs!
    let editor_ro = ui_app
        .open_view_editor(None, false)
        .await
        .expect("open_view_editor read-only");
    let mut ro_facts = editor_ro.facts();
    editor_ro
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Escaped ReadOnly SaveAs".into(),
                command_id: Some("cmd-ro-save-as".into()),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let ro_fact = tokio::time::timeout(DEADLINE, ro_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ro_fact.kind, "validation_blocked");
    drop(ro_facts);
    editor_ro.close().await;

    // 4. Restore write auth, then activate read-only ceiling while `editor_live` is open -> SaveAs blocked!
    ui_app.set_write_authorization(true).await.unwrap();
    ui_app.set_read_only_ceiling(true).await.unwrap();
    editor_live
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Escaped Ceiling SaveAs".into(),
                command_id: Some("cmd-ceiling-save-as".into()),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let f3 = tokio::time::timeout(DEADLINE, live_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f3.kind, "validation_blocked");

    // 5. Lift read-only ceiling, revoke management auth while `editor_live` still has `subscription.runNow`!
    ui_app.set_read_only_ceiling(false).await.unwrap();
    ui_app
        .set_management_authorization(false, false, None)
        .await
        .unwrap();
    let live_snap_no_mgmt: ViewEditorSnapshot =
        serde_json::from_str(&editor_live.snapshot().unwrap().json).unwrap();
    assert!(!live_snap_no_mgmt.permissions.allow_management_actions);
    assert!(!live_snap_no_mgmt.validation_errors.is_empty());

    editor_live
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Escaped Mgmt Action SaveAs".into(),
                command_id: Some("cmd-mgmt-revoked-save-as".into()),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let f4 = tokio::time::timeout(DEADLINE, live_facts.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f4.kind, "validation_blocked");
    assert_eq!(
        direct_lib
            .view_store()
            .list(String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        initial_view_count,
        "zero views may be persisted across all revoked/read-only Save and SaveAs attempts"
    );

    drop(live_facts);
    editor_live.close().await;
    let _ = ui_app.close().await;
    let _ = daemon_lib.close().await;
    drop(direct_lib);
    drop(owner);
    host.close().await.expect("close host");
}

#[tokio::test]
async fn p1_connection_self_confirmation_persistence_and_remote_attach_race() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host_a_root = tmp.path().join("host-a");
    let host_b_root = tmp.path().join("host-b");
    let cache_a1 = tmp.path().join("cache-a1");
    let cache_a2 = tmp.path().join("cache-a2");
    let cache_b = tmp.path().join("cache-b");
    std::fs::create_dir_all(&cache_a1).unwrap();
    std::fs::create_dir_all(&cache_a2).unwrap();
    std::fs::create_dir_all(&cache_b).unwrap();

    let host_a = TroveHost::initialize(host_config(host_a_root))
        .await
        .expect("init host_a");
    let ep_a = host_a.listen().expect("listen host_a");
    Library::local(host_a.files().owner(), WS_P0)
        .catalog()
        .initialize()
        .await
        .expect("init host_a catalog");
    let host_b = TroveHost::initialize(host_config(host_b_root))
        .await
        .expect("init host_b");
    let ep_b = host_b.listen().expect("listen host_b");

    let grant_a = host_a.grant_file_workspace(WS_P0).unwrap();
    let grant_b = host_b.grant_file_workspace(WS_P0).unwrap();
    let lib_a1 = TroveLibrary::connect_daemon(
        ep_a.platform.to_str().unwrap().into(),
        None,
        WS_P0.into(),
        Some(grant_a.clone()),
        cache_a1.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect lib_a1");
    let lib_a2 = TroveLibrary::connect_daemon(
        ep_a.platform.to_str().unwrap().into(),
        None,
        WS_P0.into(),
        Some(grant_a),
        cache_a2.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect lib_a2 (same daemon as lib_a1)");
    let lib_b = TroveLibrary::connect_daemon(
        ep_b.platform.to_str().unwrap().into(),
        None,
        WS_P0.into(),
        Some(grant_b),
        cache_b.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect lib_b (distinct daemon)");

    let ui_app =
        TroveUiApp::from_library(lib_a1.clone(), "mac-a".into(), None).expect("TroveUiApp");
    let coord1 = ui_app.open_coordinator(None, None).await.expect("coord1");

    // Bug #3: connection_poll_remote_library_watermarks & attach_remote_sync_library MUST reject BOTH
    // the exact primary Arc<TroveLibrary> AND a second handle to the SAME backing daemon,
    // even with a spoofed distinct `remote_node_id`!
    assert!(matches!(
        coord1
            .connection_poll_remote_library_watermarks("spoofed-peer-1".into(), lib_a1.clone())
            .await,
        Err(UiFfiError::FailedPrecondition { .. })
    ));
    assert!(matches!(
        coord1
            .connection_poll_remote_library_watermarks("spoofed-peer-2".into(), lib_a2.clone())
            .await,
        Err(UiFfiError::FailedPrecondition { .. })
    ));
    assert!(matches!(
        ui_app
            .attach_remote_sync_library("spoofed-peer-2".into(), lib_a2.clone())
            .await,
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // Bug #4: Confirmed sync state MUST survive coordinator recreation!
    ui_app
        .attach_remote_sync_library("nas-b".into(), lib_b.clone())
        .await
        .expect("attach distinct lib_b");
    let local_version = Library::local(host_a.files().owner(), WS_P0)
        .state()
        .await
        .unwrap()
        .applied_version;
    coord1
        .dispatch_connection_json(
            serde_json::to_string(&ConnectionIntent::RecordLocalWrite {
                commit_id: "cmd-persist-confirmed".into(),
                local_version: local_version.clone(),
                remote_sync_configured: true,
            })
            .unwrap(),
        )
        .await
        .expect("RecordLocalWrite on coord1");
    coord1
        .dispatch_connection_json(
            serde_json::to_string(&ConnectionIntent::ConfirmRemoteWatermark {
                commit_ids: vec!["cmd-persist-confirmed".into()],
                watermark: "nas-b:wm-1".into(),
            })
            .unwrap(),
        )
        .await
        .expect("ConfirmRemoteWatermark on coord1");
    let conn1_snap: ConnectionSnapshot =
        serde_json::from_str(&coord1.connection_snapshot_json().unwrap()).unwrap();
    assert!(
        matches!(
            conn1_snap.sync_commits["cmd-persist-confirmed"].state,
            trove_ui::SyncCommitState::RemoteConfirmed { .. }
        ),
        "coord1 must reflect RemoteConfirmed: {:?}",
        conn1_snap.sync_commits["cmd-persist-confirmed"]
    );
    let _ = close_coordinator_with_acks(&coord1).await;

    let coord2 = ui_app
        .open_coordinator(None, None)
        .await
        .expect("reopened coord2");

    // Bug #5: Concurrent attach/detach race MUST NEVER leave split-brain between target_status_json
    // and live `remote_sync` peer slot!
    for round in 0..16 {
        let node = format!("nas-race-{round}");
        let (r1, r2) = tokio::join!(
            ui_app.attach_remote_sync_library(node.clone(), lib_b.clone()),
            ui_app.detach_remote_sync_library(),
        );
        assert!(r1.is_ok(), "attach round {round} failed: {r1:?}");
        assert!(r2.is_ok(), "detach round {round} failed: {r2:?}");
        let status: serde_json::Value =
            serde_json::from_str(&ui_app.target_status_json().unwrap()).unwrap();
        let configured = status["remote_sync_configured"].as_bool().unwrap();
        let poll_res = coord2.connection_poll_remote_watermarks().await;
        if configured {
            assert_eq!(status["remote_sync_node_id"].as_str(), Some(node.as_str()));
            if let Err(UiFfiError::FailedPrecondition { ref message }) = poll_res {
                assert!(
                    !message.contains("no remote sync peer attached"),
                    "split-brain: status says configured=true but peer slot is None!"
                );
            }
        } else {
            assert!(status["remote_sync_node_id"].is_null());
            assert!(
                matches!(
                    poll_res,
                    Err(UiFfiError::FailedPrecondition { ref message })
                        if message.contains("no remote sync peer attached")
                ),
                "split-brain: status says configured=false but poll saw attached peer: {poll_res:?}"
            );
        }
    }

    let _ = close_coordinator_with_acks(&coord2).await;
    let _ = ui_app.close().await;
    let _ = lib_a1.close().await;
    let _ = lib_a2.close().await;
    let _ = lib_b.close().await;
    host_a.close().await.expect("close host_a");
    host_b.close().await.expect("close host_b");
}

#[tokio::test]
async fn p1_management_lifecycle_same_file_workspace_and_activity_close_drain() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host_root = tmp.path().join("host-p1-fixes");
    let app_cache = tmp.path().join("cache-p1-fixes");
    std::fs::create_dir_all(&app_cache).unwrap();

    let host = TroveHost::initialize(host_config(host_root))
        .await
        .expect("init host");
    let bare_lib = Library::local(host.files().owner().clone(), WS_P0);
    bare_lib.catalog().initialize().await.expect("init catalog");
    bare_lib
        .view_store()
        .initialize()
        .await
        .expect("init view_store");
    let endpoints = host.listen().expect("listen host");
    let grant = host.grant_file_workspace(WS_P0).unwrap();

    // Connect WITHOUT management_sock so `library_has_local_mgmt_sock == false`.
    let daemon_lib = TroveLibrary::connect_daemon(
        endpoints.platform.to_str().unwrap().into(),
        None,
        WS_P0.into(),
        Some(grant),
        app_cache.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect daemon_lib");
    let ui_app = TroveUiApp::from_library(daemon_lib.clone(), "mac-p1-fix".into(), None)
        .expect("TroveUiApp");

    // Bug #6: Attach TWO TroveUiPortableManagement handles; closing #1 must preserve #2's auth and
    // route `resume_job` to live #2; dropping #2 without close() must clear auth & routing!
    let status0: serde_json::Value =
        serde_json::from_str(&ui_app.target_status_json().unwrap()).unwrap();
    assert_eq!(status0["capabilities"]["local_management"], false);

    let m1 = ui_app
        .open_portable_management_unix(endpoints.management.to_str().unwrap().into(), WS_P0.into())
        .expect("attach m1");
    let m2 = ui_app
        .open_portable_management_unix(endpoints.management.to_str().unwrap().into(), WS_P0.into())
        .expect("attach m2");
    let status_two: serde_json::Value =
        serde_json::from_str(&ui_app.target_status_json().unwrap()).unwrap();
    assert_eq!(status_two["capabilities"]["local_management"], true);

    // Close m1 -> m2 is still alive, so local_management MUST stay true and resume_job routes to m2!
    let m1_report = m1.close().await;
    assert!(m1_report.clean);
    let status_after_m1: serde_json::Value =
        serde_json::from_str(&ui_app.target_status_json().unwrap()).unwrap();
    assert_eq!(
        status_after_m1["capabilities"]["local_management"], true,
        "closing one of two management handles must NOT wipe remaining live handle's auth"
    );
    ui_app
        .resume_job("nonexistent-live-check".into())
        .await
        .expect("resume_job must route to remaining live m2, skipping closed m1");

    // Drop m2 WITHOUT calling close() -> Drop MUST remove handle & clear stale auth!
    drop(m2);
    drop(m1);
    let status_after_drop: serde_json::Value =
        serde_json::from_str(&ui_app.target_status_json().unwrap()).unwrap();
    assert_eq!(
        status_after_drop["capabilities"]["local_management"], false,
        "dropping last management handle without close() must clear local_management auth"
    );
    assert!(status_after_drop["management_node_id"].is_null());
    assert!(matches!(
        ui_app.resume_job("nonexistent-after-drop".into()).await,
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    // Bug #7: Stepping between two distinct occurrences of the EXACT SAME `file_id` MUST update
    // coordinator `WorkspaceSnapshot`'s `MediaPaneBinding` (`row_id`, `binding_id`, `alias_occurrence`, `title`)!
    let coord = ui_app
        .open_coordinator(None, None)
        .await
        .expect("open_coordinator");
    let shared_file_id = uuid::Uuid::now_v7().to_string();
    let shared_hash = "e".repeat(64);
    let media_pane_id = open_media_pane_in_coordinator(
        &coord,
        MediaPaneBinding {
            title: "Initial".into(),
            row_id: "row-init".into(),
            work_id: Some("work-init".into()),
            artifact_id: None,
            binding_id: Some("bind-init".into()),
            file_id: shared_file_id.clone(),
            expected_hash: shared_hash.clone(),
            expected_size: 4096,
            alias_occurrence: Some("init/photo.png".into()),
            media_kind: MediaItemKind::Image,
        },
    )
    .await;
    let split_ws: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let tab_id = split_ws.active_tab_id.clone();
    let mut ws_states = coord.workspace_states_json();

    let target_occ_1 = MediaOpenTarget {
        session_id: "sess-same-file".into(),
        query_generation: 1,
        row_id: "row-occ-1".into(),
        title: "First Occurrence".into(),
        work_id: Some("work-1".into()),
        artifact_id: Some("art-1".into()),
        binding_id: Some("bind-1".into()),
        file_id: shared_file_id.clone(),
        expected_hash: shared_hash.clone(),
        expected_size: 4096,
        alias_occurrence: Some("dir-a/photo.png".into()),
        media_kind: MediaItemKind::Image,
    };
    let target_occ_2 = MediaOpenTarget {
        session_id: "sess-same-file".into(),
        query_generation: 1,
        row_id: "row-occ-2".into(),
        title: "Second Occurrence".into(),
        work_id: Some("work-2".into()),
        artifact_id: Some("art-2".into()),
        binding_id: Some("bind-2".into()),
        file_id: shared_file_id.clone(),
        expected_hash: shared_hash,
        expected_size: 4096,
        alias_occurrence: Some("dir-b/photo.png".into()),
        media_kind: MediaItemKind::Image,
    };
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::OpenSequence {
                sequence: MediaSequence::Works {
                    groups: vec![
                        WorkMediaGroup {
                            work_id: "work-1".into(),
                            title: "Work 1".into(),
                            rating100: None,
                            members: vec![target_occ_1],
                        },
                        WorkMediaGroup {
                            work_id: "work-2".into(),
                            title: "Work 2".into(),
                            rating100: None,
                            members: vec![target_occ_2],
                        },
                    ],
                },
                group_index: 0,
                member_index: 0,
            })
            .unwrap(),
        )
        .await
        .expect("OpenSequence same-file occurrences");
    let _ = wait_json_stream(&mut ws_states, |s: &trove_ui::WorkspaceSnapshot| {
        s.tabs[&tab_id]
            .root
            .find_pane(&media_pane_id)
            .and_then(|p| p.as_media())
            .and_then(|m| m.binding.as_ref())
            .is_some_and(|b| b.row_id == "row-occ-1")
    })
    .await;

    let before_step: serde_json::Value = serde_json::from_str(
        &coord
            .media_stage_snapshot_json(media_pane_id.clone())
            .unwrap(),
    )
    .unwrap();
    // Step Right onto the SECOND occurrence of the SAME file_id!
    coord
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: before_step["open_id"].as_str().unwrap().to_owned(),
            })
            .unwrap(),
        )
        .await
        .expect("NavigateNextItem to second occurrence of same file");
    let (_, ws_after_step) = wait_json_stream(&mut ws_states, |s: &trove_ui::WorkspaceSnapshot| {
        s.tabs[&tab_id]
            .root
            .find_pane(&media_pane_id)
            .and_then(|p| p.as_media())
            .and_then(|m| m.binding.as_ref())
            .is_some_and(|b| b.row_id == "row-occ-2")
    })
    .await;
    let bound_after = ws_after_step.tabs[&tab_id]
        .root
        .find_pane(&media_pane_id)
        .unwrap()
        .as_media()
        .unwrap()
        .binding
        .as_ref()
        .expect("media pane binding");
    assert_eq!(bound_after.file_id, shared_file_id);
    assert_eq!(bound_after.title, "Second Occurrence");
    assert_eq!(bound_after.binding_id.as_deref(), Some("bind-2"));
    assert_eq!(
        bound_after.alias_occurrence.as_deref(),
        Some("dir-b/photo.png")
    );
    drop(ws_states);
    drive_coord_media_pane_close_with_acks(&coord, &media_pane_id).await;
    assert!(close_coordinator_with_acks(&coord).await.clean);

    // Bug #8: Portable `TroveUiPortableManagement::close()` MUST honestly drain host-owned
    // `StopWatchJobProgress` directives (clean when acked; non-clean on timeout!).
    ui_app
        .set_management_authorization(false, true, Some("nas-web".into()))
        .await
        .expect("authorize nas-web");
    let watch_key = trove_ui::JobObservationKey {
        node_id: "nas-web".into(),
        workspace_id: WS_P0.into(),
        namespace: "trove".into(),
        run_command_id: "job-watch-drain-1".into(),
    };

    // 8a. Clean host-acknowledged close via `claim_ready_json("activity")` -> complete Start & Stop -> `close()`.
    let pm_clean = ui_app
        .open_portable_management(Some("nas-web".into()))
        .expect("open pm_clean");
    let _ = pm_clean
        .dispatch_activity_json(
            serde_json::to_string(&trove_ui::ActivityIntent::AcquireObservation {
                key: watch_key.clone(),
                observer_id: "obs-clean".into(),
            })
            .unwrap(),
        )
        .await
        .expect("AcquireObservation");
    let start_claimed: Vec<serde_json::Value> =
        serde_json::from_str(&pm_clean.claim_ready_json("activity".into()).unwrap()).unwrap();
    let start_task: UiTaskRef = serde_json::from_value(start_claimed[0]["task"].clone()).unwrap();
    pm_clean
        .complete_work_json(
            start_task.clone(),
            serde_json::to_string(&trove_ui::ActivityReply::WatchAcknowledged {
                key: watch_key.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("complete StartWatchJobProgress");
    assert_eq!(
        pm_clean
            .acknowledge_activity_batch(vec![start_task])
            .unwrap(),
        1
    );

    let _ = pm_clean
        .dispatch_activity_json(serde_json::to_string(&trove_ui::ActivityIntent::Close).unwrap())
        .await
        .expect("dispatch ActivityIntent::Close");
    let stop_claimed: Vec<serde_json::Value> =
        serde_json::from_str(&pm_clean.claim_ready_json("activity".into()).unwrap()).unwrap();
    for item in stop_claimed {
        if let Ok(task) = serde_json::from_value::<UiTaskRef>(item["task"].clone()) {
            let _ = pm_clean
                .complete_work_json(
                    task.clone(),
                    serde_json::to_string(&trove_ui::ActivityReply::WatchAcknowledged {
                        key: watch_key.clone(),
                    })
                    .unwrap(),
                )
                .await
                .expect("complete StopWatchJobProgress");
            let _ = pm_clean.acknowledge_activity_batch(vec![task]);
        }
    }
    let clean_report = pm_clean.close().await;
    assert!(
        clean_report.clean,
        "host-acknowledged portable management close must report clean: {clean_report:?}"
    );

    // 8b. Unacknowledged claimed host task MUST NOT falsely report `clean: true`!
    let stuck_app = TroveUiApp::from_library(daemon_lib.clone(), "mac-p1-stuck".into(), None)
        .expect("stuck TroveUiApp");
    let pm_stuck = stuck_app
        .open_portable_management(Some("nas-web".into()))
        .expect("open pm_stuck");
    let _ = pm_stuck
        .dispatch_activity_json(
            serde_json::to_string(&trove_ui::ActivityIntent::AcquireObservation {
                key: watch_key,
                observer_id: "obs-stuck".into(),
            })
            .unwrap(),
        )
        .await
        .expect("AcquireObservation stuck");
    let stuck_claimed: Vec<serde_json::Value> =
        serde_json::from_str(&pm_stuck.claim_ready_json("activity".into()).unwrap()).unwrap();
    let stuck_task: UiTaskRef = serde_json::from_value(stuck_claimed[0]["task"].clone()).unwrap();
    let stuck_report = pm_stuck.close().await;
    assert!(
        !stuck_report.clean,
        "unacknowledged claimed activity task MUST NOT report clean: {stuck_report:?}"
    );
    drop(pm_stuck);
    let _ = stuck_app.acknowledge_retained_management_cancellation(stuck_task);
    let stuck_app_close = stuck_app.close().await;
    assert!(
        !stuck_app_close.clean,
        "parent app close must retain non-clean child drain report: {stuck_app_close:?}"
    );

    let app_close = ui_app.close().await;
    assert!(app_close.clean, "ui_app close: {app_close:?}");
    let lib_close = daemon_lib.close().await;
    assert_eq!(lib_close.first_error, None);
    host.close().await.expect("close host");
}

#[tokio::test]
async fn initialize_local_and_management_authorization_enforcement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fresh_root = dir.path().join("fresh-local-lib");
    let fresh_root_str = fresh_root.to_string_lossy().to_string();

    // 1. Fresh unprovisioned directory fails open_existing, succeeds with initialize_local
    //    without seeding example fixtures, and subsequently reopens with open_existing.
    let err = TroveLibrary::open_existing(
        fresh_root_str.clone(),
        "local".into(),
        LibraryLocation::Local,
    )
    .await
    .err()
    .expect("unprovisioned directory must fail open_existing");
    assert_eq!(err, LibraryError::Host);

    let init_lib = TroveLibrary::initialize_local(fresh_root_str.clone(), "local".into())
        .await
        .expect("initialize_local must bootstrap unprovisioned root");
    assert!(
        init_lib.snapshot().entries.is_empty(),
        "initialize_local must create a clean empty library without example fixtures"
    );
    let close_init = init_lib.close().await;
    assert_eq!(close_init.first_error, None);

    let reopened =
        TroveLibrary::open_existing(fresh_root_str, "local".into(), LibraryLocation::Local)
            .await
            .expect("reopening initialized local library must succeed");
    assert!(reopened.snapshot().entries.is_empty());

    // 2. Explicit management authorization restriction closes existing live management handles
    //    and blocks subsequent open_portable_management_unix / open_portable_management_paired fail-closed.
    let daemon_dir = tempfile::tempdir().expect("daemon tempdir");
    let host_root = daemon_dir.path().join("host-auth");
    let app_cache = daemon_dir.path().join("client-cache");
    std::fs::create_dir_all(&app_cache).unwrap();
    let host = TroveHost::initialize(host_config(host_root))
        .await
        .expect("init host");
    let bare_lib = Library::local(host.files().owner().clone(), WS_P0);
    bare_lib.catalog().initialize().await.expect("init catalog");
    bare_lib
        .view_store()
        .initialize()
        .await
        .expect("init view_store");
    let endpoints = host.listen().expect("listen host");
    let daemon_lib = TroveLibrary::connect_daemon(
        endpoints.platform.to_string_lossy().to_string(),
        Some(endpoints.management.to_string_lossy().to_string()),
        "local".into(),
        None,
        app_cache.to_string_lossy().to_string(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect_daemon");
    let app = TroveUiApp::from_library(daemon_lib.clone(), "mac-local".into(), None)
        .expect("open TroveUiApp");
    let mgmt = app
        .open_portable_management_unix(
            endpoints.management.to_string_lossy().to_string(),
            "local".into(),
        )
        .expect("open local portable management while allowed");

    // Disable local & remote management authorization: must close live handle AND reject re-open.
    let status_json = app
        .set_management_authorization(false, false, None)
        .await
        .expect("disable management authorization");
    let status: serde_json::Value = serde_json::from_str(&status_json).expect("status json");
    assert_eq!(status["capabilities"]["local_management"], false);
    assert_eq!(status["capabilities"]["remote_management"], false);
    assert!(
        mgmt.snapshot_json().is_err(),
        "disabling management authorization must close already-attached local management handle"
    );

    let denied_unix = app
        .open_portable_management_unix(
            endpoints.management.to_string_lossy().to_string(),
            "local".into(),
        )
        .err()
        .expect(
            "open_portable_management_unix must fail closed when local management is explicitly disabled",
        );
    assert!(
        matches!(denied_unix, UiFfiError::PermissionDenied { .. }),
        "expected PermissionDenied, got {denied_unix:?}"
    );

    let denied_paired = app
        .open_portable_management_paired("tok-secret".into(), "local".into())
        .err()
        .expect("open_portable_management_paired must fail closed when remote management is explicitly disabled");
    assert!(
        matches!(denied_paired, UiFfiError::PermissionDenied { .. }),
        "expected PermissionDenied, got {denied_paired:?}"
    );

    // Re-enabling local management allows re-opening cleanly.
    let _ = app
        .set_management_authorization(true, false, Some("mac-local".into()))
        .await
        .expect("re-enable local management");
    let mgmt2 = app
        .open_portable_management_unix(
            endpoints.management.to_string_lossy().to_string(),
            "local".into(),
        )
        .expect("open local portable management after re-enabling");
    let _ = mgmt2.close().await;

    let app_close = app.close().await;
    assert!(app_close.clean, "app close: {app_close:?}");
    let d_close = daemon_lib.close().await;
    assert_eq!(d_close.first_error, None);
    let r_close = reopened.close().await;
    assert_eq!(r_close.first_error, None);
    host.close().await.expect("close daemon host");
}

// ============================================================================
// Native `open_existing` Pair Continuous Revocation, F03 Reconciliation &
// Save-As Ledger, B05 Restore Zero-Position Guard, and S2B FFI Bridge Tests
// ============================================================================

#[tokio::test]
async fn native_open_existing_pair_live_revocation_and_binding_checks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let remote_root = tmp.path().join("native-pair-remote");
    let local_root = tmp.path().join("native-pair-local");
    let staging = tmp.path().join("native-pair-staging");
    std::fs::create_dir_all(&staging).unwrap();

    // 1. Start real remote HTTPS peer with FileService + ImagePreview RPC.
    let remote_host = TroveHost::initialize(host_config(remote_root))
        .await
        .expect("init remote host");
    let remote_owner = remote_host.files().owner().clone();
    let remote_lib = Library::new(
        weft_core::client::Client::direct(remote_owner.clone()),
        WS_P0,
    );

    let orig_a_bytes = generate_multichunk_png(480, 480, 41);
    let prev_a_bytes = generate_multichunk_png(440, 440, 42);
    let orig_b_bytes = generate_multichunk_png(480, 480, 51);
    let prev_b_bytes = generate_multichunk_png(440, 440, 52);
    let orig_b_replacement_bytes = generate_multichunk_png(460, 460, 53);
    let orig_c_bytes = generate_multichunk_png(480, 480, 61);
    let prev_c_bytes = generate_multichunk_png(440, 440, 62);

    let (orig_a_id, orig_a_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:orig-a",
        "native-pair-orig-a.png",
        &orig_a_bytes,
        "image/png",
    )
    .await;
    let (prev_a_id, prev_a_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:prev-a",
        "native-pair-prev-a.png",
        &prev_a_bytes,
        "image/png",
    )
    .await;
    let (orig_b_id, orig_b_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:orig-b",
        "native-pair-orig-b.png",
        &orig_b_bytes,
        "image/png",
    )
    .await;
    // Keep a second unrelated item referencing the SAME CAS blob as `orig_b` so replacing
    // `orig_b`'s binding leaves the CAS hash authorized in `WS_P0` and specifically proves
    // live per-Item binding verification returns `SourceChanged`!
    let _ = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:orig-b-shared-cas",
        "native-pair-orig-b-shared-cas.png",
        &orig_b_bytes,
        "image/png",
    )
    .await;
    let (prev_b_id, prev_b_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:prev-b",
        "native-pair-prev-b.png",
        &prev_b_bytes,
        "image/png",
    )
    .await;
    let (_, orig_b_replacement_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:orig-b-repl",
        "native-pair-orig-b-repl.png",
        &orig_b_replacement_bytes,
        "image/png",
    )
    .await;
    let (orig_c_id, orig_c_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:orig-c",
        "native-pair-orig-c.png",
        &orig_c_bytes,
        "image/png",
    )
    .await;
    let (prev_c_id, prev_c_file) = seed_file_item(
        &remote_host,
        &remote_lib,
        &staging,
        "native-pair:prev-c",
        "native-pair-prev-c.png",
        &prev_c_bytes,
        "image/png",
    )
    .await;

    let preview_svc = TestImagePreviewService::new(remote_owner.clone(), WS_P0, "remote-nas");
    for (src_id, out_id, out_file) in [
        (&orig_a_id, &prev_a_id, &prev_a_file),
        (&orig_b_id, &prev_b_id, &prev_b_file),
        (&orig_c_id, &prev_c_id, &prev_c_file),
    ] {
        preview_svc.register_mapping(
            src_id.clone(),
            TestPreviewMapping {
                output_item_id: out_id.clone(),
                output_file: out_file.clone(),
                orig_w: 480,
                orig_h: 480,
                out_w: 440,
                out_h: 440,
            },
        );
    }

    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("self-signed");
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let bearer_token = "f".repeat(64);
    let rotated_token = "9".repeat(64);
    let lan =
        weft_core::lan::LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), &bearer_token)
            .expect("LanConfig");
    let lan = remote_host
        .files()
        .with_lan_files(lan, "trove", WS_P0)
        .expect("attach LAN files");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS listener");
    let remote_url = format!(
        "https://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    );
    let lan_stop = weft_core::CancellationToken::new();
    let lan_stop_task = lan_stop.clone();
    let lan_router = trove_core::library::preview::register(
        weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            remote_owner.clone(),
            false,
            "trove",
            WS_P0,
        )),
        preview_svc.clone(),
    );
    let lan_service = weft_core::rpc::configured_service(lan_router);
    let lan_task = tokio::spawn(async move {
        let _ = weft_core::lan::serve_lan_service(listener, lan_service, lan_stop_task, lan).await;
    });

    // 2. Provision local host root with enabled pairing "lan-peer", then close it so we open via
    //    `TroveLibrary::open_existing` (Backing::Native + LibraryLocation::Pair, NOT connect_daemon).
    let make_pair_req =
        |token: &str, enabled: bool| weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WS_P0.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "lan-peer".into(),
            base_url: remote_url.clone(),
            trusted_cert_pem: cert_pem.clone(),
            bearer_token: token.into(),
            enabled,
            ssh_loopback: false,
            ..Default::default()
        };
    {
        let init_local = TroveHost::initialize(host_config(local_root.clone()))
            .await
            .expect("init local host");
        init_local
            .files()
            .owner()
            .item_pair(make_pair_req(&bearer_token, true))
            .await
            .expect("save initial pairing");
        init_local.close().await.expect("close initial local host");
    }
    let local_root_str = local_root.to_string_lossy().to_string();

    // =========================================================================
    // Phase A: Local pairing disabled while remote bearer token stays valid &
    //          zero catalog/directory changes occur.
    // =========================================================================
    {
        let paired_lib = TroveLibrary::open_existing(
            local_root_str.clone(),
            WS_P0.into(),
            LibraryLocation::Pair {
                pairing_id: "lan-peer".into(),
            },
        )
        .await
        .expect("open_existing paired native library");

        let target_a = LibraryMediaOpenTarget {
            item_id: orig_a_id.clone(),
            entry_id: String::new(),
            display_name: "native-pair-orig-a.png".into(),
            expected_hash: orig_a_file.hash.clone(),
            expected_size: orig_a_file.size,
            media_type: "image/png".into(),
        };
        let orig_warm = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig_warm");
        let orig_cold = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig_cold");
        assert_eq!(
            read_media_slice(&orig_warm, 0, 64)
                .await
                .expect("warm orig chunk 0"),
            &orig_a_bytes[..64]
        );

        let orig_for_preview = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig for preview_image");
        let prev_warm = paired_lib
            .preview_image(orig_for_preview)
            .await
            .expect("preview_image on native pair");
        assert_eq!(
            read_media_slice(&prev_warm, 0, 64)
                .await
                .expect("warm preview chunk 0"),
            &prev_a_bytes[..64]
        );

        let orig_for_select = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig for select_image");
        let img_sel = paired_lib
            .select_image(orig_for_select)
            .expect("select_image on native pair");
        let prev_cold = img_sel
            .prepare_preview()
            .await
            .expect("prepare_preview on native pair");

        // Disable local pairing directly on the native host's Owner while remote stays 100% valid!
        let local_owner = paired_lib
            .native_host()
            .expect("open_existing exposes Backing::Native host")
            .files()
            .owner();
        local_owner
            .item_pair(make_pair_req(&bearer_token, false))
            .await
            .expect("disable local pairing");
        drop(local_owner);

        // Warm chunk-0 original read MUST fail closed & recycle handle!
        assert_eq!(
            read_media_slice(&orig_warm, 0, 64)
                .await
                .expect_err("warm original read MUST fail after local pairing disabled"),
            MediaError::Io
        );
        wait_session_closed(&orig_warm.media()).await;
        assert_eq!(
            read_media_slice(&orig_warm, 0, 16)
                .await
                .expect_err("recycled original handle must return Closed"),
            MediaError::Closed
        );

        // Cold chunk-1 original read MUST fail closed & recycle handle!
        assert_eq!(
            read_media_slice(&orig_cold, CHUNK_SIZE as u64, 64)
                .await
                .expect_err("cold original read MUST fail after local pairing disabled"),
            MediaError::Io
        );
        wait_session_closed(&orig_cold.media()).await;

        // Warm chunk-0 derived preview read MUST fail closed & recycle handle!
        assert_eq!(
            read_media_slice(&prev_warm, 0, 64)
                .await
                .expect_err("warm preview read MUST fail after local pairing disabled"),
            MediaError::Io
        );
        wait_session_closed(&prev_warm.media()).await;

        // Cold chunk-1 derived preview read MUST fail closed & recycle handle!
        assert_eq!(
            read_session_slice(&prev_cold.media(), CHUNK_SIZE as u64, 64)
                .await
                .expect_err("cold preview read MUST fail after local pairing disabled"),
            MediaError::Io
        );
        wait_session_closed(&prev_cold.media()).await;

        // Re-opening original MUST fail closed!
        assert_eq!(
            paired_lib
                .open_media_target(target_a)
                .await
                .err()
                .expect("reopen original while pairing disabled MUST fail"),
            LibraryError::PermissionDenied
        );

        let img_close = img_sel.owned_cancel_and_wait().await;
        assert!(img_close.media_drained);
        let lib_close = paired_lib.close().await;
        assert!(
            lib_close.cache_closed
                && lib_close.client_local_drained
                && lib_close.host_closed == Some(true),
            "native pair close must recycle handles cleanly: {lib_close:?}"
        );

        // Re-opening `open_existing` while local pairing is disabled MUST fail closed!
        let reopen_err = TroveLibrary::open_existing(
            local_root_str.clone(),
            WS_P0.into(),
            LibraryLocation::Pair {
                pairing_id: "lan-peer".into(),
            },
        )
        .await
        .err()
        .expect("open_existing while pairing disabled MUST fail closed");
        assert_eq!(reopen_err, LibraryError::PermissionDenied);
    }

    // =========================================================================
    // Phase B: Local pairing credential rotation while enabled stays true ->
    //          warm original & preview handles MUST fail closed immediately!
    // =========================================================================
    {
        let local_host = TroveHost::open(host_config(local_root.clone()))
            .await
            .expect("reopen local host to re-enable pairing");
        local_host
            .files()
            .owner()
            .item_pair(make_pair_req(&bearer_token, true))
            .await
            .expect("re-enable pairing");
        local_host.close().await.expect("close local host");

        let paired_lib = TroveLibrary::open_existing(
            local_root_str.clone(),
            WS_P0.into(),
            LibraryLocation::Pair {
                pairing_id: "lan-peer".into(),
            },
        )
        .await
        .expect("open_existing paired native library for rotation test");

        let target_a = LibraryMediaOpenTarget {
            item_id: orig_a_id.clone(),
            entry_id: String::new(),
            display_name: "native-pair-orig-a.png".into(),
            expected_hash: orig_a_file.hash.clone(),
            expected_size: orig_a_file.size,
            media_type: "image/png".into(),
        };
        let orig_rot = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig_rot");
        assert_eq!(
            read_media_slice(&orig_rot, 0, 64)
                .await
                .expect("warm orig_rot"),
            &orig_a_bytes[..64]
        );
        let orig_for_prev = paired_lib
            .open_media_target(target_a)
            .await
            .expect("open orig_for_prev");
        let prev_rot = paired_lib
            .preview_image(orig_for_prev)
            .await
            .expect("open prev_rot");
        assert_eq!(
            read_media_slice(&prev_rot, 0, 64)
                .await
                .expect("warm prev_rot"),
            &prev_a_bytes[..64]
        );

        // Rotate local bearer token while keeping pairing enabled=true!
        let local_owner = paired_lib.native_host().unwrap().files().owner();
        local_owner
            .item_pair(make_pair_req(&rotated_token, true))
            .await
            .expect("rotate local pairing bearer token");
        drop(local_owner);

        assert_eq!(
            read_media_slice(&orig_rot, 0, 64)
                .await
                .expect_err("warm orig MUST fail closed after pairing credential rotation"),
            MediaError::Io
        );
        wait_session_closed(&orig_rot.media()).await;
        assert_eq!(
            read_media_slice(&prev_rot, 0, 64)
                .await
                .expect_err("warm preview MUST fail closed after pairing credential rotation"),
            MediaError::Io
        );
        wait_session_closed(&prev_rot.media()).await;

        let close = paired_lib.close().await;
        assert!(
            close.cache_closed && close.client_local_drained && close.host_closed == Some(true)
        );
    }

    // =========================================================================
    // Phase C: Derived output deleted (original stays readable) AND original
    //          source Item replaced/deleted (both original & preview fail closed)!
    // =========================================================================
    {
        let local_host = TroveHost::open(host_config(local_root.clone()))
            .await
            .expect("reopen local host to restore pairing");
        local_host
            .files()
            .owner()
            .item_pair(make_pair_req(&bearer_token, true))
            .await
            .expect("restore pairing");
        local_host.close().await.expect("close local host");

        let paired_lib = TroveLibrary::open_existing(
            local_root_str,
            WS_P0.into(),
            LibraryLocation::Pair {
                pairing_id: "lan-peer".into(),
            },
        )
        .await
        .expect("open_existing paired native library for binding revocation test");

        // C1: Delete derived preview output Item `prev_a_id` -> preview fails closed, original readable!
        let target_a = LibraryMediaOpenTarget {
            item_id: orig_a_id.clone(),
            entry_id: String::new(),
            display_name: "native-pair-orig-a.png".into(),
            expected_hash: orig_a_file.hash.clone(),
            expected_size: orig_a_file.size,
            media_type: "image/png".into(),
        };
        let orig_a = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig_a");
        assert_eq!(
            read_media_slice(&orig_a, 0, 64).await.expect("warm orig_a"),
            &orig_a_bytes[..64]
        );
        let orig_a_for_prev = paired_lib
            .open_media_target(target_a.clone())
            .await
            .expect("open orig_a_for_prev");
        let prev_a_warm = paired_lib
            .preview_image(orig_a_for_prev)
            .await
            .expect("open prev_a_warm");
        assert_eq!(
            read_media_slice(&prev_a_warm, 0, 64)
                .await
                .expect("warm prev_a_warm"),
            &prev_a_bytes[..64]
        );

        remote_lib
            .apply(
                "native-pair:delete-prev-a".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(prev_a_id.clone()),
                }],
            )
            .await
            .expect("delete derived preview prev_a");

        assert_eq!(
            read_media_slice(&prev_a_warm, 0, 64)
                .await
                .expect_err("deleted derived preview MUST fail closed on warm hit"),
            MediaError::Io
        );
        wait_session_closed(&prev_a_warm.media()).await;
        // Original A MUST remain readable!
        assert_eq!(
            read_media_slice(&orig_a, 0, 64)
                .await
                .expect("original A must remain readable after derived preview deletion"),
            &orig_a_bytes[..64]
        );
        orig_a.close().await.expect("close orig_a");

        // C2: Replace original source Item `orig_b_id` file binding -> BOTH original AND preview fail closed!
        let target_b = LibraryMediaOpenTarget {
            item_id: orig_b_id.clone(),
            entry_id: String::new(),
            display_name: "native-pair-orig-b.png".into(),
            expected_hash: orig_b_file.hash.clone(),
            expected_size: orig_b_file.size,
            media_type: "image/png".into(),
        };
        let orig_b = paired_lib
            .open_media_target(target_b.clone())
            .await
            .expect("open orig_b");
        assert_eq!(
            read_media_slice(&orig_b, 0, 64).await.expect("warm orig_b"),
            &orig_b_bytes[..64]
        );
        let orig_b_for_prev = paired_lib
            .open_media_target(target_b)
            .await
            .expect("open orig_b_for_prev");
        let prev_b = paired_lib
            .preview_image(orig_b_for_prev)
            .await
            .expect("open prev_b");
        assert_eq!(
            read_media_slice(&prev_b, 0, 64).await.expect("warm prev_b"),
            &prev_b_bytes[..64]
        );

        remote_lib
            .apply(
                "native-pair:replace-orig-b".into(),
                None,
                vec![ItemMutation::SetFile {
                    item: ItemRef::Id(orig_b_id.clone()),
                    file: orig_b_replacement_file,
                }],
            )
            .await
            .expect("replace orig_b file binding");

        assert_eq!(
            read_media_slice(&orig_b, 0, 64)
                .await
                .expect_err("replaced original MUST fail closed with SourceChanged"),
            MediaError::SourceChanged
        );
        wait_session_closed(&orig_b.media()).await;
        assert_eq!(
            read_media_slice(&prev_b, 0, 64)
                .await
                .expect_err("derived preview MUST fail closed when source Item replaced"),
            MediaError::SourceChanged
        );
        wait_session_closed(&prev_b.media()).await;

        // C3: Delete original source Item `orig_c_id` -> BOTH original AND preview fail closed!
        let target_c = LibraryMediaOpenTarget {
            item_id: orig_c_id.clone(),
            entry_id: String::new(),
            display_name: "native-pair-orig-c.png".into(),
            expected_hash: orig_c_file.hash.clone(),
            expected_size: orig_c_file.size,
            media_type: "image/png".into(),
        };
        let orig_c = paired_lib
            .open_media_target(target_c.clone())
            .await
            .expect("open orig_c");
        assert_eq!(
            read_media_slice(&orig_c, 0, 64).await.expect("warm orig_c"),
            &orig_c_bytes[..64]
        );
        let orig_c_for_prev = paired_lib
            .open_media_target(target_c)
            .await
            .expect("open orig_c_for_prev");
        let prev_c = paired_lib
            .preview_image(orig_c_for_prev)
            .await
            .expect("open prev_c");
        assert_eq!(
            read_media_slice(&prev_c, 0, 64).await.expect("warm prev_c"),
            &prev_c_bytes[..64]
        );

        remote_lib
            .apply(
                "native-pair:delete-orig-c".into(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(orig_c_id.clone()),
                }],
            )
            .await
            .expect("delete orig_c");

        assert_eq!(
            read_media_slice(&orig_c, 0, 64)
                .await
                .expect_err("deleted original MUST fail closed"),
            MediaError::Io
        );
        wait_session_closed(&orig_c.media()).await;
        assert_eq!(
            read_media_slice(&prev_c, 0, 64)
                .await
                .expect_err("derived preview MUST fail closed when source Item deleted"),
            MediaError::Io
        );
        wait_session_closed(&prev_c.media()).await;

        let close = paired_lib.close().await;
        assert!(
            close.cache_closed && close.client_local_drained && close.host_closed == Some(true),
            "native pair binding revocation close must be clean: {close:?}"
        );
    }

    lan_stop.cancel();
    let _ = lan_task.await;
    drop(remote_lib);
    drop(remote_owner);
    remote_host.close().await.expect("close remote host");
}

const FAULT_PASS_THROUGH: u8 = 0;
const FAULT_COMMIT_THEN_DROP_NEXT_APPLY: u8 = 1;
const FAULT_TRANSIENT_UNAVAILABLE: u8 = 2;
const FAULT_TRANSIENT_RESOURCE_EXHAUSTED: u8 = 3;
const FAULT_CORRUPT_MANIFEST_IDENTITY: u8 = 4;

const UDS_FAULT_PASS_THROUGH: u8 = 0;
const UDS_FAULT_DROP_CONNECTION: u8 = 1;
const UDS_FAULT_RETURN_CONNECT_UNKNOWN: u8 = 2;

#[derive(Default)]
struct WatchGate {
    ready: tokio::sync::Notify,
    release: weft_core::CancellationToken,
}

/// Launch a real loopback HTTP/2 Connect server backed by `remote_owner` with deterministic
/// fault injection (`CommitThenDropNextApply`, `TransientUnavailable`, `ResourceExhausted`,
/// `CorruptManifestIdentity`) and an optional request counter.
async fn spawn_counted_fault_injecting_loopback_rpc(
    remote_owner: Arc<weft_core::service::Owner>,
    file_store: Option<weft_core::files::FileStore>,
    workspace: &'static str,
    fault_mode: Arc<std::sync::atomic::AtomicU8>,
    request_count: Option<Arc<std::sync::atomic::AtomicUsize>>,
    watch_gate: Option<Arc<WatchGate>>,
) -> (
    String,
    weft_core::CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    use http_body_util::{Either, Full};
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        server::conn::auto::Builder as AutoBuilder,
    };
    use std::sync::atomic::Ordering;
    use tower::Service;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fault-injecting loopback listener");
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
        remote_owner,
        false,
        "trove",
        workspace,
    ));
    let rpc_service = weft_core::rpc::configured_service(router);
    let (file_http, file_service) = match file_store {
        Some(store) => {
            let fhttp = weft_core::file_http::FileHttp::new(store.clone());
            let fsvc = weft_core::files::service_with_http(store, fhttp.clone());
            (Some(fhttp), Some(fsvc))
        }
        None => (None, None),
    };
    let stop = weft_core::CancellationToken::new();
    let stop_task = stop.clone();

    let handle = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = stop_task.cancelled() => break,
                Some(_) = conns.join_next() => {},
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let svc = rpc_service.clone();
                    let fsvc = file_service.clone();
                    let fhttp = file_http.clone();
                    let mode = fault_mode.clone();
                    let counter = request_count.clone();
                    let watch_gate = watch_gate.clone();
                    let conn_stop = stop_task.clone();
                    conns.spawn(async move {
                        let hyper_svc = hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                            let mut svc = svc.clone();
                            let fsvc = fsvc.clone();
                            let fhttp = fhttp.clone();
                            let mode = mode.clone();
                            let counter = counter.clone();
                            let watch_gate = watch_gate.clone();
                            async move {
                                if let Some(ref c) = counter {
                                    c.fetch_add(1, Ordering::SeqCst);
                                }
                                let path = req.uri().path().to_owned();
                                let cur = mode.load(Ordering::Acquire);
                                if cur == FAULT_TRANSIENT_UNAVAILABLE {
                                    let resp = http::Response::builder()
                                        .status(http::StatusCode::SERVICE_UNAVAILABLE)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Either::Left(Either::Left(Full::new(bytes::Bytes::from_static(
                                            br#"{"code":"unavailable","message":"simulated transient outage"}"#,
                                        )))))
                                        .unwrap();
                                    return Ok::<_, std::convert::Infallible>(resp);
                                }
                                if cur == FAULT_TRANSIENT_RESOURCE_EXHAUSTED
                                    && path.ends_with("/ReplayIntent")
                                    && mode.compare_exchange(cur, FAULT_PASS_THROUGH, Ordering::AcqRel, Ordering::Acquire).is_ok()
                                {
                                    let resp = http::Response::builder()
                                        .status(http::StatusCode::TOO_MANY_REQUESTS)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Either::Left(Either::Left(Full::new(bytes::Bytes::from_static(
                                            br#"{"code":"resource_exhausted","message":"simulated rate limit"}"#,
                                        )))))
                                        .unwrap();
                                    return Ok::<_, std::convert::Infallible>(resp);
                                }
                                if cur == FAULT_CORRUPT_MANIFEST_IDENTITY
                                    && path.ends_with("/weft.files.v1.FileService/Manifest")
                                {
                                    // Valid protobuf FileManifest { hash: "000...000", size: 16 }
                                    // whose hash differs from requested hash -> triggers FileError::Integrity!
                                    let mut payload = Vec::with_capacity(68);
                                    payload.push(0x0a); // field 1 (string hash)
                                    payload.push(64);
                                    payload.extend_from_slice(&[b'0'; 64]);
                                    payload.push(0x10); // field 2 (uint64 size)
                                    payload.push(16);
                                    let resp = http::Response::builder()
                                        .status(http::StatusCode::OK)
                                        .header(http::header::CONTENT_TYPE, "application/proto")
                                        .body(Either::Left(Either::Left(Full::new(bytes::Bytes::from(payload)))))
                                        .unwrap();
                                    return Ok::<_, std::convert::Infallible>(resp);
                                }
                                if cur == FAULT_COMMIT_THEN_DROP_NEXT_APPLY
                                    && path.ends_with("/Apply")
                                    && mode
                                        .compare_exchange(
                                            FAULT_COMMIT_THEN_DROP_NEXT_APPLY,
                                            FAULT_PASS_THROUGH,
                                            Ordering::AcqRel,
                                            Ordering::Acquire,
                                        )
                                        .is_ok()
                                {
                                    // Forward to real server so commit succeeds, then drop receipt!
                                    let _ = svc.call(req).await;
                                    let resp = http::Response::builder()
                                        .status(http::StatusCode::SERVICE_UNAVAILABLE)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Either::Left(Either::Left(Full::new(bytes::Bytes::from_static(
                                            br#"{"code":"unavailable","message":"response dropped after server commit"}"#,
                                        )))))
                                        .unwrap();
                                    return Ok::<_, std::convert::Infallible>(resp);
                                }
                                if path.starts_with("/weft/files/")
                                    && let Some(http_files) = fhttp
                                {
                                    let resp = http_files.handle(req).await;
                                    return Ok::<_, std::convert::Infallible>(
                                        resp.map(|b| Either::Left(Either::Right(b))),
                                    );
                                }
                                if path.starts_with("/weft.files.v1.FileService/")
                                    && let Some(mut file_svc) = fsvc
                                {
                                    let upstream = file_svc
                                        .call(req)
                                        .await
                                        .expect("infallible file connect service");
                                    return Ok::<_, std::convert::Infallible>(
                                        upstream.map(Either::Right),
                                    );
                                }
                                let upstream = svc.call(req).await.expect("infallible connect service");
                                if path.ends_with("/Watch") && let Some(gate) = watch_gate {
                                    gate.ready.notify_one();
                                    gate.release.cancelled().await;
                                }
                                Ok::<_, std::convert::Infallible>(upstream.map(Either::Right))
                            }
                        });
                        let builder = AutoBuilder::new(TokioExecutor::new());
                        let conn = builder.serve_connection(TokioIo::new(stream), hyper_svc);
                        tokio::pin!(conn);
                        tokio::select! {
                            _ = &mut conn => {},
                            _ = conn_stop.cancelled() => {
                                conn.as_mut().graceful_shutdown();
                                let _ = conn.await;
                            }
                        }
                    });
                }
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });

    (url, stop, handle)
}

async fn spawn_fault_injecting_loopback_rpc(
    remote_owner: Arc<weft_core::service::Owner>,
    workspace: &'static str,
    fault_mode: Arc<std::sync::atomic::AtomicU8>,
) -> (
    String,
    weft_core::CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    spawn_counted_fault_injecting_loopback_rpc(
        remote_owner,
        None,
        workspace,
        fault_mode,
        None,
        None,
    )
    .await
}

/// Launch a fault-injecting Unix socket proxy in front of a daemon socket.
/// Supports pass-through, connection drop (`ConnectError::unavailable`), and Connect HTTP
/// `ErrorCode::Unknown` responses during pairing pre-checks.
async fn spawn_fault_injecting_uds_proxy(
    proxy_sock: PathBuf,
    target_sock: PathBuf,
    fault_mode: Arc<std::sync::atomic::AtomicU8>,
) -> (weft_core::CancellationToken, tokio::task::JoinHandle<()>) {
    use http_body_util::Full;
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        server::conn::auto::Builder as AutoBuilder,
    };
    use std::sync::atomic::Ordering;
    let _ = std::fs::remove_file(&proxy_sock);
    let listener = tokio::net::UnixListener::bind(&proxy_sock).expect("bind uds proxy");
    let stop = weft_core::CancellationToken::new();
    let stop_task = stop.clone();

    let handle = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = stop_task.cancelled() => break,
                Some(_) = conns.join_next() => {},
                accepted = listener.accept() => {
                    let Ok((mut client, _)) = accepted else { break };
                    let mode = fault_mode.swap(UDS_FAULT_PASS_THROUGH, Ordering::AcqRel);
                    if mode == UDS_FAULT_DROP_CONNECTION {
                        drop(client);
                        continue;
                    }
                    if mode == UDS_FAULT_RETURN_CONNECT_UNKNOWN {
                        let conn_stop = stop_task.clone();
                        conns.spawn(async move {
                            let hyper_svc = hyper::service::service_fn(
                                |_req: http::Request<hyper::body::Incoming>| async move {
                                    let resp = http::Response::builder()
                                        .status(http::StatusCode::INTERNAL_SERVER_ERROR)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Full::new(bytes::Bytes::from_static(
                                            br#"{"code":"unknown","message":"injected unknown pairing precheck error"}"#,
                                        )))
                                        .unwrap();
                                    Ok::<_, std::convert::Infallible>(resp)
                                },
                            );
                            let builder = AutoBuilder::new(TokioExecutor::new());
                            let conn = builder.serve_connection(TokioIo::new(client), hyper_svc);
                            tokio::pin!(conn);
                            tokio::select! {
                                _ = &mut conn => {},
                                _ = conn_stop.cancelled() => {
                                    conn.as_mut().graceful_shutdown();
                                    let _ = conn.await;
                                }
                            }
                        });
                        continue;
                    }
                    let target = target_sock.clone();
                    conns.spawn(async move {
                        if let Ok(mut upstream) = tokio::net::UnixStream::connect(&target).await {
                            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                        }
                    });
                }
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });

    (stop, handle)
}

#[tokio::test]
async fn action_center_reconcile_transient_precheck_and_view_editor_save_as_ledger() {
    use std::sync::atomic::{AtomicU8, Ordering};

    let tmp = tempfile::tempdir().expect("tempdir");
    let remote_root = tmp.path().join("f03-remote");
    let local_root = tmp.path().join("f03-local");
    let pair_cache = tmp.path().join("f03-cache");
    let mgmt_proxy_sock = tmp.path().join("f03-mgmt-proxy.sock");
    std::fs::create_dir_all(&pair_cache).unwrap();

    // 1. Seed a real Work + a persisted source View on the remote host.
    let remote_host = TroveHost::initialize(host_config(remote_root))
        .await
        .expect("init remote host");
    let remote_owner = remote_host.files().owner().clone();
    let remote_lib = Library::new(
        weft_core::client::Client::direct(remote_owner.clone()),
        WS_P0,
    );

    let work_id = remote_lib
        .apply(
            "f03:seed-work".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "w".into(),
                kind: ItemContentKind::Metadata,
                types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                title: "F03 Reconcile Work".into(),
                properties: [(SOURCE_PROVIDER.into(), "f03-fixture".into())].into(),
                file: None,
            }],
        )
        .await
        .expect("seed work")
        .created_items["w"]
        .clone();

    let mut source_view_spec = trove_core::library::views::presets::app_builtin_views_with_refs(
        &trove_core::library::views::presets::AppBuiltinMountRefs::default(),
        trove_ui::driver::CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
    )
    .into_iter()
    .find(|p| p.id == "recent_imports")
    .expect("recent_imports preset")
    .spec;
    source_view_spec.name = "F03 Source View".into();
    source_view_spec.mount = None;
    let source_view_id = remote_lib
        .view_store()
        .create("f03:seed-view".into(), None, source_view_spec, true)
        .await
        .expect("seed source view")
        .created_items[trove_core::library::views::CREATED_VIEW]
        .clone();

    // 2. Launch fault-injecting loopback RPC server & UDS management proxy.
    let rpc_fault = Arc::new(AtomicU8::new(FAULT_PASS_THROUGH));
    // Watch delivery rechecks the same pairing as the foreground command. Keep real
    // watch responses pending until W3 has observed revocation through its own precheck.
    let watch_gate = Arc::new(WatchGate::default());
    let (remote_url, rpc_stop, rpc_task) = spawn_counted_fault_injecting_loopback_rpc(
        remote_owner.clone(),
        None,
        WS_P0,
        rpc_fault.clone(),
        None,
        Some(watch_gate.clone()),
    )
    .await;

    let local_host = TroveHost::initialize(host_config(local_root))
        .await
        .expect("init local host");
    let local_endpoints = local_host.listen().expect("local listen");
    let bearer_token = "a".repeat(64);
    let make_pair_req = |enabled: bool| weft_core::proto::weft::items::v1::PairRequest {
        scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: WS_P0.into(),
            ..Default::default()
        })
        .into(),
        pairing_id: "f03-peer".into(),
        base_url: remote_url.clone(),
        trusted_cert_pem: String::new(),
        bearer_token: bearer_token.clone(),
        enabled,
        ssh_loopback: true,
        ..Default::default()
    };
    local_host
        .files()
        .owner()
        .item_pair(make_pair_req(true))
        .await
        .expect("register loopback pairing");

    let mgmt_fault = Arc::new(AtomicU8::new(UDS_FAULT_PASS_THROUGH));
    let (proxy_stop, proxy_task) = spawn_fault_injecting_uds_proxy(
        mgmt_proxy_sock.clone(),
        local_endpoints.management.clone(),
        mgmt_fault.clone(),
    )
    .await;

    let paired_lib = TroveLibrary::connect_daemon(
        local_endpoints.platform.to_string_lossy().to_string(),
        Some(mgmt_proxy_sock.to_string_lossy().to_string()),
        WS_P0.into(),
        None,
        pair_cache.to_string_lossy().to_string(),
        LibraryLocation::Pair {
            pairing_id: "f03-peer".into(),
        },
    )
    .await
    .expect("connect paired library through proxies");

    let app = TroveUiApp::from_library(paired_lib.clone(), "mac-f03".into(), None)
        .expect("open TroveUiApp");
    let coord = app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    let mut ac_states = coord.action_center_states_json();

    // =========================================================================
    // Part A: ActionCenter transient pairing pre-check & receipt RPC errors
    //         keep W1 in UnknownAwaitingReconcile (original command_id) and
    //         keep W2 strictly Queued until recovery!
    // =========================================================================
    let cmd_w1 = "cmd-f03-w1".to_owned();
    let cmd_w2 = "cmd-f03-w2".to_owned();
    rpc_fault.store(FAULT_COMMIT_THEN_DROP_NEXT_APPLY, Ordering::Release);

    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_w1.clone(),
                work_id: work_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 5 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch W1");

    // Enqueue W2 on the EXACT same Work immediately behind W1!
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_w2.clone(),
                work_id: work_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: Some(100),
                input: WorkRatingInput::Stars { stars: 3 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .expect("enqueue W2");

    let (_, snap_unknown) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_w1)
            .is_some_and(|r| matches!(r.status, CommandStatus::UnknownAwaitingReconcile { .. }))
    })
    .await;
    assert_eq!(
        snap_unknown.commands[&cmd_w2].status,
        CommandStatus::Queued,
        "W2 MUST remain Queued while W1 is UnknownAwaitingReconcile"
    );
    // Confirm W1 actually committed on upstream server (rating100 == 100)!
    let upstream_w = remote_lib.get(work_id.clone()).await.expect("get work");
    assert_eq!(
        upstream_w
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(100)
    );

    tokio::time::timeout(DEADLINE, watch_gate.ready.notified())
        .await
        .expect("watch response pending");
    let assert_live = || {
        let view = paired_lib.snapshot();
        assert!(
            !view.closing && !view.closed && view.error.is_none(),
            "paired session: {view:?}"
        );
    };
    assert_live();

    // 1st reconciliation attempt: transient Unavailable during pairing pre-check!
    mgmt_fault.store(UDS_FAULT_DROP_CONNECTION, Ordering::Release);
    let ac_obs = coord
        .observe_action_center()
        .expect("observe_action_center");
    let mut ac_facts = ac_obs.facts().expect("ac facts");
    coord
        .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
        .await
        .expect("dispatch ReconcilePending during pairing outage");
    tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(ev)) = ac_facts.next().await {
            if ev.kind == "awaiting_reconcile" && ev.json.contains(&cmd_w1) {
                return;
            }
        }
        panic!("expected awaiting_reconcile fact on transient pairing pre-check failure");
    })
    .await
    .expect("wait awaiting_reconcile after transient pairing outage");

    assert_eq!(
        mgmt_fault.load(Ordering::Acquire),
        UDS_FAULT_PASS_THROUGH,
        "pairing connection was not dropped"
    );
    assert_live();
    let snap_after_pairing_outage: ActionCenterSnapshot =
        serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
    assert!(
        matches!(
            snap_after_pairing_outage.commands[&cmd_w1].status,
            CommandStatus::UnknownAwaitingReconcile { .. }
        ),
        "transient pairing pre-check failure MUST keep W1 UnknownAwaitingReconcile: {:?}",
        snap_after_pairing_outage.commands[&cmd_w1].status
    );
    assert_eq!(
        snap_after_pairing_outage.commands[&cmd_w2].status,
        CommandStatus::Queued,
        "W2 MUST NOT prematurely dispatch after transient pairing pre-check error"
    );

    // 1b reconciliation attempt: Connect ErrorCode::Unknown during pairing pre-check!
    mgmt_fault.store(UDS_FAULT_RETURN_CONNECT_UNKNOWN, Ordering::Release);
    coord
        .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
        .await
        .expect("dispatch ReconcilePending during pairing Connect Unknown error");
    tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(ev)) = ac_facts.next().await {
            if ev.kind == "awaiting_reconcile" && ev.json.contains(&cmd_w1) {
                return;
            }
        }
        panic!("expected awaiting_reconcile fact on Connect ErrorCode::Unknown pairing pre-check");
    })
    .await
    .expect("wait awaiting_reconcile after pairing Connect Unknown");
    assert_eq!(
        mgmt_fault.load(Ordering::Acquire),
        UDS_FAULT_PASS_THROUGH,
        "pairing Unknown fault was not consumed"
    );
    assert_live();
    let snap_after_pairing_unknown: ActionCenterSnapshot =
        serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
    assert!(
        matches!(
            &snap_after_pairing_unknown.commands[&cmd_w1].status,
            CommandStatus::UnknownAwaitingReconcile { reason } if reason.contains("injected unknown pairing precheck error")
        ),
        "Connect ErrorCode::Unknown during pairing pre-check MUST keep W1 UnknownAwaitingReconcile: {:?}",
        snap_after_pairing_unknown.commands[&cmd_w1].status
    );
    assert_eq!(
        snap_after_pairing_unknown.commands[&cmd_w2].status,
        CommandStatus::Queued,
        "W2 MUST remain Queued when pairing pre-check returns Connect ErrorCode::Unknown"
    );

    // 2nd reconciliation attempt: pairing OK, receipt RPC hits transient ResourceExhausted!
    rpc_fault.store(FAULT_TRANSIENT_RESOURCE_EXHAUSTED, Ordering::Release);
    coord
        .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
        .await
        .expect("dispatch ReconcilePending during RPC ResourceExhausted");
    tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(ev)) = ac_facts.next().await {
            if ev.kind == "awaiting_reconcile" && ev.json.contains(&cmd_w1) {
                return;
            }
        }
        panic!("expected awaiting_reconcile fact on ResourceExhausted receipt check");
    })
    .await
    .expect("wait awaiting_reconcile after ResourceExhausted");

    assert_eq!(
        rpc_fault.load(Ordering::Acquire),
        FAULT_PASS_THROUGH,
        "receipt rate limit was not consumed"
    );
    assert_live();
    let snap_after_rate_limit: ActionCenterSnapshot =
        serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
    assert!(
        matches!(
            &snap_after_rate_limit.commands[&cmd_w1].status,
            CommandStatus::UnknownAwaitingReconcile { reason } if reason.contains("simulated rate limit")
        ),
        "ResourceExhausted during receipt check MUST keep W1 UnknownAwaitingReconcile"
    );
    assert_eq!(
        snap_after_rate_limit.commands[&cmd_w2].status,
        CommandStatus::Queued
    );
    let upstream_still_w1 = remote_lib.get(work_id.clone()).await.expect("get work");
    assert_eq!(
        upstream_still_w1
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(100),
        "W2 must not have executed while W1 was still unreconciled"
    );

    // 3rd reconciliation attempt after recovery -> W1 confirms Succeeded (applied once),
    // then W2 pumps and commits 3 stars (60)!
    coord
        .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
        .await
        .expect("dispatch ReconcilePending after recovery");

    let (_, snap_recovered) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_w1)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
            && s.commands
                .get(&cmd_w2)
                .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert!(matches!(
        snap_recovered.commands[&cmd_w1].status,
        CommandStatus::Succeeded { .. }
    ));
    assert_live();
    let upstream_after_w2 = remote_lib.get(work_id.clone()).await.expect("get work");
    assert_eq!(
        upstream_after_w2
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(60)
    );

    // =========================================================================
    // Part B: ViewEditor Save-As Ledger survives full close() + drop + reopen!
    // =========================================================================
    let editor1 = app
        .open_view_editor(Some(source_view_id.clone()), false)
        .await
        .expect("open editor1");
    let mut ed1_states = editor1.states();
    rpc_fault.store(FAULT_COMMIT_THEN_DROP_NEXT_APPLY, Ordering::Release);
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "F03 Saved Copy".into(),
                command_id: None,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch SaveAs on editor1");

    let (_, ed1_err_snap) = wait_envelope(&mut ed1_states, |s: &ViewEditorSnapshot| {
        matches!(s.phase, ViewEditorPhase::Error { .. }) && s.pending_save_as.is_some()
    })
    .await;
    let orig_save_as_cmd_id = ed1_err_snap
        .pending_save_as
        .as_ref()
        .expect("pending_save_as retained on uncertain failure")
        .command_id
        .clone();
    assert!(!orig_save_as_cmd_id.is_empty());

    // Confirm server ALREADY created the view before dropping response!
    let created_before_close: Vec<_> = trove_ui::driver::list_persisted_views(&remote_lib)
        .await
        .expect("list remote views")
        .into_iter()
        .filter(|v| v.spec.name == "F03 Saved Copy")
        .collect();
    assert_eq!(created_before_close.len(), 1);
    let committed_view_id = created_before_close[0].item_id.clone();

    // Completely close & drop editor1!
    let ed1_close = editor1.close().await;
    assert!(ed1_close.clean, "editor1 close: {ed1_close:?}");
    drop(ed1_states);
    drop(editor1);

    let journal = app
        .open_command_journal(None)
        .expect("open_command_journal");
    let ledger_json = journal
        .load_save_as_ledger_json(app.save_as_library_identity())
        .await
        .expect("load save_as ledger");
    assert!(
        ledger_json.contains(&orig_save_as_cmd_id),
        "app journal MUST retain original Save-As command_id after editor1 close/drop: {ledger_json}"
    );

    // Open brand-new editor2 on the same controller -> MUST hydrate original command_id & reconcile!
    let editor2 = app
        .open_view_editor(Some(source_view_id.clone()), false)
        .await
        .expect("open brand-new editor2");
    let pending_json = editor2
        .pending_save_as_json()
        .expect("pending_save_as_json")
        .expect("editor2 must hydrate pending Save-As from app journal");
    let pending_cmd: trove_ui::PendingSaveAsCommand =
        serde_json::from_str(&pending_json).expect("decode pending Save-As");
    assert_eq!(pending_cmd.command_id, orig_save_as_cmd_id);
    assert!(pending_cmd.awaiting_reconcile);

    let mut ed2_states = editor2.states();
    editor2
        .reconcile_pending_save_as()
        .await
        .expect("reconcile_pending_save_as on editor2");
    let (_, ed2_saved) = wait_envelope(&mut ed2_states, |s: &ViewEditorSnapshot| {
        matches!(s.phase, ViewEditorPhase::Saved) && s.pending_save_as.is_none()
    })
    .await;
    assert_eq!(ed2_saved.phase, ViewEditorPhase::Saved);

    // Strictly ONE view exists in the library (same item_id, zero duplicates!), journal cleared!
    let after_reconcile: Vec<_> = trove_ui::driver::list_persisted_views(&remote_lib)
        .await
        .expect("list remote views after reconcile")
        .into_iter()
        .filter(|v| v.spec.name == "F03 Saved Copy")
        .collect();
    assert_eq!(after_reconcile.len(), 1);
    assert_eq!(after_reconcile[0].item_id, committed_view_id);
    let cleared_ledger_val: serde_json::Value = serde_json::from_str(
        &journal
            .load_save_as_ledger_json(app.save_as_library_identity())
            .await
            .expect("load cleared ledger"),
    )
    .expect("parse cleared ledger json");
    assert_eq!(
        cleared_ledger_val["entries"].as_array().map(Vec::len),
        Some(0)
    );
    let _ = editor2.close().await;

    // =========================================================================
    // Part C: Contrast deterministic local pairing revocation -> Failed!
    // =========================================================================
    let cmd_w3 = "cmd-f03-w3".to_owned();
    rpc_fault.store(FAULT_COMMIT_THEN_DROP_NEXT_APPLY, Ordering::Release);
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_w3.clone(),
                work_id: work_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: Some(60),
                input: WorkRatingInput::Stars { stars: 4 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch W3");
    let _ = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_w3)
            .is_some_and(|r| matches!(r.status, CommandStatus::UnknownAwaitingReconcile { .. }))
    })
    .await;

    // Disable local pairing deterministically!
    local_host
        .files()
        .owner()
        .item_pair(make_pair_req(false))
        .await
        .expect("disable local pairing");

    coord
        .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
        .await
        .expect("dispatch ReconcilePending after pairing revocation");
    let (_, snap_revoked) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get(&cmd_w3)
            .is_some_and(|r| matches!(r.status, CommandStatus::Failed { .. }))
    })
    .await;
    match &snap_revoked.commands[&cmd_w3].status {
        CommandStatus::Failed { error } => {
            assert_eq!(error.code, trove_ui::UiErrorCode::PermissionDenied);
        }
        other => panic!("expected deterministic Failed(PermissionDenied), got {other:?}"),
    }

    assert_live();
    watch_gate.release.cancel();
    let mut views = paired_lib.states();
    tokio::time::timeout(DEADLINE, async {
        while let Some(Ok(view)) = views.next().await {
            if view.closing {
                assert_eq!(view.error, Some(LibraryError::PermissionDenied));
                return;
            }
        }
        panic!("watch ended before observing revoked pairing");
    })
    .await
    .expect("watch observes pairing revocation");
    drop(views);
    drop(ac_facts);
    drop(ac_states);
    let app_close = app.close().await;
    assert!(app_close.clean, "app close: {app_close:?}");
    let lib_close = paired_lib.close().await;
    assert!(lib_close.cache_closed && lib_close.client_local_drained);
    proxy_stop.cancel();
    proxy_task.await.expect("management proxy stopped");
    rpc_stop.cancel();
    rpc_task.await.expect("loopback RPC stopped");
    local_host.close().await.expect("close local host");
    drop(remote_lib);
    drop(remote_owner);
    remote_host.close().await.expect("close remote host");
}

#[tokio::test]
async fn media_stage_restore_zero_position_guard_and_settled_flow() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host_root = tmp.path().join("b05-host");
    let staging = tmp.path().join("b05-staging");
    std::fs::create_dir_all(&staging).unwrap();

    let host = TroveHost::initialize(host_config(host_root))
        .await
        .expect("init host");
    let owner = host.files().owner().clone();
    let lib_direct = Library::new(weft_core::client::Client::direct(owner.clone()), WS_P0);
    lib_direct
        .catalog()
        .initialize()
        .await
        .expect("init catalog");
    lib_direct
        .view_store()
        .initialize()
        .await
        .expect("init view_store");

    let mp4_bytes = generate_playable_multichunk_mp4(&staging, "b05.mp4", 7);
    let (mp4_item_id, mp4_file) = seed_file_item(
        &host,
        &lib_direct,
        &staging,
        "b05:mp4",
        "b05.mp4",
        &mp4_bytes,
        "video/mp4",
    )
    .await;

    let library = TroveLibrary::from_host(host.clone(), WS_P0.into(), LibraryLocation::Local)
        .await
        .expect("from_host");
    let app =
        TroveUiApp::from_library(library.clone(), "mac-b05".into(), None).expect("from_library");

    let target = MediaOpenTarget {
        session_id: "b05-view".into(),
        query_generation: 1,
        row_id: "row-b05".into(),
        title: "b05.mp4".into(),
        work_id: None,
        artifact_id: None,
        binding_id: None,
        file_id: mp4_item_id.clone(),
        expected_hash: mp4_file.hash.clone(),
        expected_size: mp4_file.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };

    // 1. Create a coordinator workspace with a split media pane paused at 83_000 ms, persist, and restore.
    let coord_init = app
        .open_coordinator(None, None)
        .await
        .expect("open coordinator");
    let _ = coord_init
        .reconcile_panes_json()
        .await
        .expect("reconcile init");
    let ws_init_snap: WorkspaceSnapshot =
        serde_json::from_str(&coord_init.workspace_snapshot_json().unwrap()).unwrap();
    let initial_tab_id = ws_init_snap.active_tab_id.clone();
    let PaneNode::Leaf(Pane {
        pane_id: initial_view_pane,
        ..
    }) = &ws_init_snap.tabs[&initial_tab_id].root
    else {
        panic!("expected initial single-pane tab");
    };
    coord_init
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: initial_tab_id,
                pane_id: initial_view_pane.clone(),
                media: MediaPaneBinding::from(&target),
            })
            .unwrap(),
        )
        .await
        .expect("open split tab");
    let ws_snap: WorkspaceSnapshot =
        serde_json::from_str(&coord_init.workspace_snapshot_json().unwrap()).unwrap();
    let split_tab_id = ws_snap.active_tab_id.clone();
    let mut media_pane_id = String::new();
    ws_snap.tabs[&split_tab_id].root.for_each_pane(&mut |pane| {
        if matches!(pane.kind, PaneKind::Media(_)) {
            media_pane_id = pane.pane_id.clone();
        }
    });
    assert!(!media_pane_id.is_empty(), "expected split media pane id");
    let mut stage = rust_state::Store::new(trove_ui::MediaStageSession::new(media_pane_id.clone()));
    let _ = stage.send(MediaStageIntent::OpenTarget {
        target: target.clone(),
    });
    let paused = stage.send(MediaStageIntent::Seek { target_ms: 83_000 });
    let progress = paused
        .view
        .to_workspace_stage_update(&split_tab_id, false)
        .unwrap();
    coord_init
        .dispatch_workspace_json(serde_json::to_string(&progress).unwrap())
        .await
        .expect("record 83_000 ms pause position");
    let persisted_ws_json = persist_coordinator_workspace_json(&coord_init);
    let opening: Vec<serde_json::Value> =
        serde_json::from_str(&coord_init.workspace_pending_work_json().unwrap()).unwrap();
    let mut retired = Vec::new();
    let (mut cloned, mut opened) = (false, false);
    for item in opening {
        let work: trove_ui::WorkspaceWork = serde_json::from_value(item["work"].clone()).unwrap();
        match work {
            trove_ui::WorkspaceWork::CloneViewSession { .. } => cloned = true,
            trove_ui::WorkspaceWork::OpenMediaInPane { pane_id, .. } => {
                assert_eq!(pane_id, media_pane_id);
                opened = true;
            }
            _ => continue,
        }
        let task: UiTaskRef = serde_json::from_value(item).unwrap();
        assert_eq!(
            coord_init.workspace_work_disposition(task.clone()).unwrap(),
            UiWorkDisposition::Outstanding
        );
        retired.push(task);
    }
    assert!(cloned && opened);
    let report = close_coordinator_with_acks(&coord_init).await;
    assert!(report.clean && report.errors.is_empty(), "{report:?}");
    for task in retired {
        assert!(
            matches!(
                coord_init.workspace_work_disposition(task.clone()),
                Ok(UiWorkDisposition::Retired) | Err(UiFfiError::Closed)
            ),
            "retired task must not remain outstanding after close"
        );
    }

    let read_ws_pos = |coord: &Arc<TroveUiCoordinatorHandle>| -> u64 {
        let snap: WorkspaceSnapshot =
            serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
        let pane = snap.tabs[&split_tab_id]
            .root
            .find_pane(&media_pane_id)
            .expect("media pane");
        let PaneKind::Media(ref m) = pane.kind else {
            panic!("expected media pane");
        };
        m.position_ms
    };

    // 2. Restore target paused at 83_000 ms -> SeekMedia accepted MUST NOT disarm guard;
    //    transient ObservePosition(0) and exit-before-ready ALL preserve 83_000 ms!
    let coord1 = app
        .open_coordinator(Some(persisted_ws_json.clone()), None)
        .await
        .expect("restore coord1");
    let _ = coord1
        .reconcile_panes_json()
        .await
        .expect("reconcile coord1");
    assert_eq!(read_ws_pos(&coord1), 83_000);
    let mut stage1_states = coord1
        .media_stage_states_json(media_pane_id.clone())
        .expect("stage1 states");
    coord1
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::RestoreTarget {
                target: target.clone(),
                position_ms: 83_000,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch RestoreTarget");

    let (_, opened1): (_, serde_json::Value) =
        wait_json_stream(&mut stage1_states, |v: &serde_json::Value| {
            json_u64(&v["active_media_generation"]) == Some(1)
                && v["playback_state"]["state"] == "paused"
        })
        .await;
    assert_eq!(
        json_u64(&opened1["restore_pending_position_ms"]),
        Some(83_000)
    );
    assert_eq!(opened1["position_is_explicit"].as_bool(), Some(false));
    assert_eq!(json_u64(&opened1["position_ms"]), Some(83_000));

    // Transient 0 observation from backend before player settles MUST NOT overwrite 83_000 ms!
    coord1
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::ObservePosition {
                media_generation: 1,
                position_ms: 0,
                duration_ms: Some(120_000),
            })
            .unwrap(),
        )
        .await
        .expect("ObservePosition(0)");
    let after_zero: serde_json::Value = serde_json::from_str(
        &coord1
            .media_stage_snapshot_json(media_pane_id.clone())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(json_u64(&after_zero["position_ms"]), Some(83_000));
    assert_eq!(
        json_u64(&after_zero["restore_pending_position_ms"]),
        Some(83_000)
    );
    assert_eq!(read_ws_pos(&coord1), 83_000);

    // Exit before playback settles -> workspace MUST STILL retain 83_000 ms!
    drop(stage1_states);
    let ws_after_stage1 = persist_coordinator_workspace_json(&coord1);
    let report1 = close_coordinator_with_acks(&coord1).await;
    assert!(report1.clean, "coord1 close: {report1:?}");

    // 3. Open error during restore MUST ALSO preserve 83_000 ms!
    let coord2 = app
        .open_coordinator(Some(ws_after_stage1), None)
        .await
        .expect("open coord2");
    let _ = coord2
        .reconcile_panes_json()
        .await
        .expect("reconcile coord2");
    assert_eq!(read_ws_pos(&coord2), 83_000);
    let mut stage2_states = coord2
        .media_stage_states_json(media_pane_id.clone())
        .expect("stage2 states");
    let mut bad_target = target.clone();
    bad_target.expected_hash = "0".repeat(64);
    coord2
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::RestoreTarget {
                target: bad_target,
                position_ms: 83_000,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch RestoreTarget with mismatching hash");
    let _ = wait_json_stream(&mut stage2_states, |v: &serde_json::Value| {
        v["playback_state"]["state"] == "error"
    })
    .await;
    assert_eq!(read_ws_pos(&coord2), 83_000);
    drop(stage2_states);
    let ws_after_stage2 = persist_coordinator_workspace_json(&coord2);
    let report2 = close_coordinator_with_acks(&coord2).await;
    assert!(report2.clean, "coord2 close: {report2:?}");

    // 4. RestorePositionSettled disarms the guard cleanly, and explicit user Seek(0) updates
    //    WorkspaceSnapshot immediately to 0!
    let coord3 = app
        .open_coordinator(Some(ws_after_stage2), None)
        .await
        .expect("open coord3");
    let _ = coord3
        .reconcile_panes_json()
        .await
        .expect("reconcile coord3");
    assert_eq!(read_ws_pos(&coord3), 83_000);
    let mut stage3_states = coord3
        .media_stage_states_json(media_pane_id.clone())
        .expect("stage3 states");
    let mut ws_states = coord3.workspace_states_json();
    coord3
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::RestoreTarget {
                target: target.clone(),
                position_ms: 83_000,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch RestoreTarget on stage3");
    let _ = wait_json_stream(&mut stage3_states, |v: &serde_json::Value| {
        json_u64(&v["active_media_generation"]) == Some(1)
    })
    .await;

    coord3
        .media_stage_restore_position_settled(media_pane_id.clone(), 1, 83_000)
        .await
        .expect("media_stage_restore_position_settled");
    let (_, settled_val): (_, serde_json::Value) =
        wait_json_stream(&mut stage3_states, |v: &serde_json::Value| {
            v["restore_pending_position_ms"].is_null()
                && json_u64(&v["position_ms"]) == Some(83_000)
        })
        .await;
    assert!(settled_val["restore_pending_position_ms"].is_null());

    // Explicit user seek to 0 MUST update WorkspaceSnapshot to 0 via the live coordinator bridge!
    coord3
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::Seek { target_ms: 0 }).unwrap(),
        )
        .await
        .expect("explicit Seek(0)");
    let _ = wait_json_stream(&mut ws_states, |snap: &WorkspaceSnapshot| {
        snap.tabs
            .get(&split_tab_id)
            .and_then(|t| t.root.find_pane(&media_pane_id))
            .is_some_and(|p| matches!(p.kind, PaneKind::Media(ref m) if m.position_ms == 0))
    })
    .await;
    assert_eq!(read_ws_pos(&coord3), 0);
    drop(ws_states);
    drop(stage3_states);
    let report3 = close_coordinator_with_acks(&coord3).await;
    assert!(report3.clean, "coord3 close: {report3:?}");

    // Late RestorePositionSettled after an explicit user Seek(0) on the SAME media_generation
    // MUST be ignored as a stale no-op (never overwriting 0 back to 83_000)!
    let coord4 = app
        .open_coordinator(Some(persisted_ws_json), None)
        .await
        .expect("open coord4");
    let _ = coord4
        .reconcile_panes_json()
        .await
        .expect("reconcile coord4");
    let mut stage4_states = coord4
        .media_stage_states_json(media_pane_id.clone())
        .expect("stage4 states");
    let mut ws4_states = coord4.workspace_states_json();
    coord4
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::RestoreTarget {
                target: target.clone(),
                position_ms: 83_000,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch RestoreTarget on stage4");
    let (_, restored_again): (_, serde_json::Value) =
        wait_json_stream(&mut stage4_states, |v: &serde_json::Value| {
            json_u64(&v["active_media_generation"]) == Some(1)
                && json_u64(&v["restore_pending_position_ms"]) == Some(83_000)
        })
        .await;
    assert_eq!(json_u64(&restored_again["position_ms"]), Some(83_000));
    coord4
        .dispatch_media_stage_json(
            media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::Seek { target_ms: 0 }).unwrap(),
        )
        .await
        .expect("explicit Seek(0) before late settle");
    coord4
        .media_stage_restore_position_settled(media_pane_id.clone(), 1, 83_000)
        .await
        .expect("late restore_position_settled");
    let late_settled_val: serde_json::Value = serde_json::from_str(
        &coord4
            .media_stage_snapshot_json(media_pane_id.clone())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        json_u64(&late_settled_val["position_ms"]),
        Some(0),
        "late RestorePositionSettled must NEVER overwrite explicit Seek(0)"
    );
    assert_eq!(
        late_settled_val["position_is_explicit"].as_bool(),
        Some(true)
    );
    assert!(late_settled_val["restore_pending_position_ms"].is_null());
    let _ = wait_json_stream(&mut ws4_states, |snap: &WorkspaceSnapshot| {
        snap.tabs
            .get(&split_tab_id)
            .and_then(|t| t.root.find_pane(&media_pane_id))
            .is_some_and(|p| matches!(p.kind, PaneKind::Media(ref m) if m.position_ms == 0))
    })
    .await;
    assert_eq!(read_ws_pos(&coord4), 0);

    drop(ws4_states);
    drop(stage4_states);
    let report4 = close_coordinator_with_acks(&coord4).await;
    assert!(report4.clean, "coord4 close: {report4:?}");
    let app_close = app.close().await;
    assert!(app_close.clean, "app close: {app_close:?}");
    let lib_close = library.close().await;
    assert_eq!(lib_close.first_error, None);
    drop(lib_direct);
    drop(owner);
    host.close().await.expect("close host");
}

#[tokio::test]
async fn ffi_s2b_view_bridges_rerandomize_row_actions_versioned_rating_and_viewport() {
    use trove_core::library::views::{
        ActionScope, FieldFormat, OrderKind, ScopedOrder, ViewActionSpec, ViewFieldDisplay,
        ViewLayout,
    };

    let tmp = tempfile::tempdir().expect("tempdir");
    let host_root = tmp.path().join("s2b-bridge-host");
    let staging = tmp.path().join("s2b-bridge-staging");
    std::fs::create_dir_all(&staging).unwrap();

    let host = TroveHost::initialize(host_config(host_root))
        .await
        .expect("init host");
    let owner = host.files().owner().clone();
    let lib_direct = Library::local(owner.clone(), WS_P0);
    lib_direct
        .catalog()
        .initialize()
        .await
        .expect("catalog init");
    lib_direct
        .view_store()
        .initialize()
        .await
        .expect("view_store init");
    let sample_png = generate_real_png(8, 8);
    let (_, file_meta) = seed_file_item(
        &host,
        &lib_direct,
        &staging,
        "s2b-bridge:sample-file",
        "bridge.png",
        &sample_png,
        "image/png",
    )
    .await;

    let mut work_ids = Vec::new();
    for idx in 0..70u32 {
        let import_ms = IMPORT_TS_MS + (idx as i64) * 1_000;
        let pres = serde_json::to_value(PresentationFacts {
            original_name: Some(format!("bridge_{idx:03}.png")),
            ..Default::default()
        })
        .unwrap();
        let mut w_props = ItemProperties::default();
        w_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("bridge-src"));
        w_props.insert(TimeField::LatestImport.property().into(), import_ms.into());
        w_props.insert(TimeField::FirstImport.property().into(), import_ms.into());
        let mut a_props = ItemProperties::default();
        a_props.insert(MEDIA_KIND.into(), "image".into());
        a_props.insert(MEDIA_MIME.into(), "image/png".into());
        a_props.insert(MEDIA_ROLE.into(), "primary".into());
        a_props.insert(PAGE_ORDINAL.into(), 1i64.into());
        a_props.insert(TimeField::LatestImport.property().into(), import_ms.into());
        a_props.insert(TimeField::FirstImport.property().into(), import_ms.into());
        a_props.insert(SOURCE_PROVIDER.into(), "bridge-src".into());
        let created = lib_direct
            .apply(
                format!("s2b-bridge:seed-{idx}"),
                None,
                vec![
                    ItemMutation::Create {
                        temp_id: "w".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                        title: format!("BridgeItem Work {idx:03}"),
                        properties: w_props,
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "a".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                        title: format!("Artifact {idx:03}"),
                        properties: a_props,
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "f".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: format!("bridge_{idx:03}.png"),
                        properties: ItemProperties::default(),
                        file: Some(file_meta.clone()),
                    },
                    ItemMutation::Link {
                        temp_id: "wa".into(),
                        parent: ItemRef::Temp("w".into()),
                        child: ItemRef::Temp("a".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: vec![],
                        name: format!("a-{idx:03}"),
                        properties: [
                            (catalog::SOURCE_PROPERTY.into(), "bridge-src".into()),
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
                        types: vec![],
                        name: format!("f-{idx:03}"),
                        properties: [
                            (catalog::SOURCE_PROPERTY.into(), "bridge-src".into()),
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
            .expect("seed work")
            .created_items;
        work_ids.push(created["w"].clone());
    }
    warm_search_until_ready(&owner, lib_direct.space(), None)
        .await
        .expect("warm search ready");

    // Create a persisted 2-layer random view WITH a row-level 5-star rating action & hidden source!
    let mut custom_spec = trove_core::library::views::presets::app_builtin_views_with_refs(
        &trove_core::library::views::presets::AppBuiltinMountRefs::default(),
        trove_ui::driver::CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
    )
    .into_iter()
    .find(|p| p.id == "recent_imports")
    .unwrap()
    .spec;
    custom_spec.name = "Multi-Layer Random + Row Rate".into();
    custom_spec.mount = None;
    custom_spec.query.groups = vec!["work.importDay".into()];
    custom_spec.query.orders = vec![
        ScopedOrder::random(Vec::<String>::new(), "layer-0-seed-a"),
        ScopedOrder::random(["work.importDay"], "layer-1-seed-b"),
    ];
    custom_spec.presentation.fields = vec![
        ViewFieldDisplay::new("work.title", FieldFormat::Text),
        ViewFieldDisplay::new("work.rating100", FieldFormat::Rating),
    ];
    custom_spec.actions =
        vec![ViewActionSpec::new("work.rate", ActionScope::Row).with_input("stars")];
    custom_spec.validate().expect("validate custom_spec");
    let custom_view_id = lib_direct
        .view_store()
        .create("s2b-bridge:custom-view".into(), None, custom_spec, true)
        .await
        .expect("create custom view")
        .created_items[trove_core::library::views::CREATED_VIEW]
        .clone();

    let library = TroveLibrary::from_host(host.clone(), WS_P0.into(), LibraryLocation::Local)
        .await
        .expect("from_host");
    let app =
        TroveUiApp::from_library(library.clone(), "mac-s2b".into(), None).expect("from_library");

    // 1. resolve_view_reference_json includes `definition_version`!
    let resolved_json = app
        .resolve_view_reference_json(custom_view_id.clone())
        .await
        .expect("resolve_view_reference_json");
    let resolved_val: serde_json::Value = serde_json::from_str(&resolved_json).unwrap();
    assert!(
        resolved_val["definition_version"].is_array()
            && !resolved_val["definition_version"]
                .as_array()
                .unwrap()
                .is_empty(),
        "resolve_view_reference_json MUST expose definition_version: {resolved_json}"
    );

    // 2. Open TWO sibling view panes (`v1`, `v2`) + search pane inside coordinator ->
    //    both carry `definition_version` + 2 random rules!
    let coord = app
        .open_coordinator(None, None)
        .await
        .expect("open_coordinator");
    let _ = coord.reconcile_panes_json().await.expect("reconcile init");
    let ws0: WorkspaceSnapshot =
        serde_json::from_str(&coord.workspace_snapshot_json().unwrap()).unwrap();
    let mut search_pane = String::new();
    ws0.tabs[&ws0.active_tab_id]
        .root
        .for_each_pane(&mut |pane| {
            if search_pane.is_empty() && matches!(pane.kind, PaneKind::View(_)) {
                search_pane = pane.pane_id.clone();
            }
        });
    assert!(!search_pane.is_empty());

    let add_custom_pane = |tab_id: &str| {
        let coord = coord.clone();
        let custom_view_id = custom_view_id.clone();
        let tab_id = tab_id.to_owned();
        async move {
            coord
                .dispatch_workspace_json(
                    serde_json::to_string(&WorkspaceIntent::AddViewTab {
                        tab_id,
                        view_id: custom_view_id,
                        title: "Multi-Layer Random".into(),
                        layout: None,
                        select: true,
                    })
                    .unwrap(),
                )
                .await
                .expect("AddViewTab");
            let summary: trove_ui::PaneReconcileSummary =
                serde_json::from_str(&coord.reconcile_panes_json().await.unwrap()).unwrap();
            summary
                .spawned_view_panes
                .into_iter()
                .next()
                .expect("spawned custom view pane")
        }
    };
    let v1_pane = add_custom_pane("tab-s2b-v1").await;
    let v2_pane = add_custom_pane("tab-s2b-v2").await;

    let mut v1_states = coord.view_states_json(v1_pane.clone()).expect("v1 states");
    let mut v2_states = coord.view_states_json(v2_pane.clone()).expect("v2 states");
    coord
        .dispatch_view_json(
            v1_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("load v1 initial");
    coord
        .dispatch_view_json(
            v2_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("load v2 initial");

    let (_, v1_snap) = wait_json_stream(&mut v1_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
    })
    .await;
    let (_, v2_snap) = wait_json_stream(&mut v2_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
    })
    .await;
    assert_eq!(v1_snap.random_order_rules.len(), 2);
    assert_eq!(v2_snap.random_order_rules.len(), 2);
    let initial_def_ver = v1_snap
        .definition_version
        .clone()
        .expect("v1 must carry definition_version");
    assert_eq!(v2_snap.definition_version.as_ref(), Some(&initial_def_ver));

    // Re-randomize ONLY layer 1 -> sibling `v2` receives BOTH updated spec AND `definition_version`!
    let layer1_rule_key = v1_snap.random_order_rules[1].rule_key.clone();
    let layer0_rule_key = v1_snap.random_order_rules[0].rule_key.clone();
    coord
        .dispatch_view_json(
            v1_pane.clone(),
            serde_json::to_string(&ViewIntent::ReRandomizeRule {
                command_id: "cmd-rerand-layer1".into(),
                rule_key: Some(layer1_rule_key),
                scope: None,
                order_index: None,
                new_seed: Some("layer-1-seed-updated".into()),
                expected_version: Some(initial_def_ver.clone()),
            })
            .unwrap(),
        )
        .await
        .expect("dispatch ReRandomizeRule layer 1");

    let (_, v1_after_r1) = wait_json_stream(&mut v1_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
            && s.definition_version.as_ref() != Some(&initial_def_ver)
            && s.definition_version.is_some()
    })
    .await;
    let ver_after_r1 = v1_after_r1.definition_version.clone().unwrap();

    let (_, v2_after_r1) = wait_json_stream(&mut v2_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.definition_version.as_ref() == Some(&ver_after_r1)
    })
    .await;
    let persisted_after_r1 = lib_direct
        .view_store()
        .get(custom_view_id.clone())
        .await
        .expect("read persisted view");
    assert_eq!(
        persisted_after_r1.spec.query.orders[0].kind,
        OrderKind::Random {
            seed: "layer-0-seed-a".into()
        },
        "layer 0 seed MUST remain untouched"
    );
    assert_eq!(
        persisted_after_r1.spec.query.orders[1].kind,
        OrderKind::Random {
            seed: "layer-1-seed-updated".into()
        },
        "layer 1 seed MUST update"
    );

    // Sibling v2 immediately re-randomizes layer 0 using its propagated definition_version!
    coord
        .dispatch_view_json(
            v2_pane.clone(),
            serde_json::to_string(&ViewIntent::ReRandomizeRule {
                command_id: "cmd-rerand-layer0".into(),
                rule_key: Some(layer0_rule_key),
                scope: None,
                order_index: None,
                new_seed: Some("layer-0-seed-updated".into()),
                expected_version: v2_after_r1.definition_version.clone(),
            })
            .unwrap(),
        )
        .await
        .expect("dispatch ReRandomizeRule layer 0 on sibling v2");
    let (_, v2_after_r2) = wait_json_stream(&mut v2_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.definition_version.as_ref() != Some(&ver_after_r1)
    })
    .await;
    let (_, v1_after_r2) = wait_json_stream(&mut v1_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.definition_version == v2_after_r2.definition_version
    })
    .await;

    // 3. A05 Row-level `available_actions` via `dispatch_view_row_action_in_pane` + A06
    //    Versioned Rating Propagation into an active search sibling pane!
    let mut search_states = coord
        .view_states_json(search_pane.clone())
        .expect("search states");
    coord
        .dispatch_view_json(
            search_pane.clone(),
            serde_json::to_string(&ViewIntent::EnterSearch).unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_view_json(
            search_pane.clone(),
            serde_json::to_string(&ViewIntent::UpdateSearchText {
                text: "BridgeItem".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    coord
        .dispatch_view_json(
            search_pane.clone(),
            serde_json::to_string(&ViewIntent::SubmitSearch).unwrap(),
        )
        .await
        .unwrap();
    let (_, search_page1) = wait_json_stream(&mut search_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.search.is_active && !s.rows.is_empty()
    })
    .await;

    fn presented(row: &trove_ui::ViewRow) -> UiRowActionTarget {
        UiRowActionTarget {
            row_id: row.row_id.clone(),
            item_id: row.item_id.clone(),
            work_id: row.work_id.clone(),
            binding_json: row
                .binding
                .as_ref()
                .map(|binding| serde_json::to_string(binding).unwrap()),
        }
    }

    let target_row = v1_after_r2
        .rows
        .iter()
        .find(|r| {
            r.work_id.as_ref().is_some_and(|wid| {
                search_page1
                    .rows
                    .iter()
                    .any(|sr| sr.work_id.as_ref() == Some(wid))
            })
        })
        .expect("shared row between custom view and search page 1");
    let target_work_id = target_row.work_id.clone().unwrap();
    let initial_search_row_ver = search_page1
        .rows
        .iter()
        .find(|sr| sr.work_id.as_ref() == Some(&target_work_id))
        .unwrap()
        .work_version
        .clone();

    let mut ac_states = coord.action_center_states_json();
    let target = presented(target_row);
    let other_work = work_ids.iter().find(|id| *id != &target_work_id).unwrap();
    let stale_targets = [
        UiRowActionTarget {
            work_id: Some(other_work.clone()),
            ..target.clone()
        },
        UiRowActionTarget {
            work_id: None,
            ..target.clone()
        },
        UiRowActionTarget {
            item_id: target.item_id.is_none().then(|| "stale-item".into()),
            ..target.clone()
        },
        UiRowActionTarget {
            binding_json: target.binding_json.is_none().then(|| "{}".into()),
            ..target.clone()
        },
        UiRowActionTarget {
            binding_json: Some(r#"{"binding_id":"old-binding"}"#.into()),
            ..target.clone()
        },
    ];
    for (index, stale) in stale_targets.into_iter().enumerate() {
        let command_id = format!("cmd-stale-row-{index}");
        let rejected = coord
            .dispatch_view_row_action_in_pane(
                v1_pane.clone(),
                stale,
                "work.rate".into(),
                command_id.clone(),
                Some(r#"{"stars":1}"#.into()),
            )
            .await;
        assert!(matches!(rejected, Err(UiFfiError::VersionChanged { .. })));
        let state: ActionCenterSnapshot =
            serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
        assert!(!state.commands.contains_key(&command_id));
    }
    for work in [&target_work_id, other_work] {
        let item = lib_direct.get(work.clone()).await.unwrap();
        assert!(!item.properties.contains_key(RATING100));
    }

    coord
        .dispatch_view_row_action_in_pane(
            v1_pane.clone(),
            target.clone(),
            "work.rate".into(),
            "cmd-row-rate-5".into(),
            Some(r#"{"stars":5}"#.into()),
        )
        .await
        .expect("dispatch_view_row_action_in_pane");

    let (_, ac_done) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-row-rate-5")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let committed_ver = match &ac_done.commands["cmd-row-rate-5"].status {
        CommandStatus::Succeeded { receipt } => {
            assert_eq!(receipt.new_rating100, Some(100));
            assert!(receipt.undo_token.is_some());
            receipt
                .confirmed_version
                .clone()
                .expect("confirmed_version")
        }
        other => panic!("expected Succeeded, got {other:?}"),
    };

    let (_, search_updated) = wait_json_stream(&mut search_states, |s: &ViewSnapshot| {
        s.search.is_active
            && s.rows.iter().any(|r| {
                r.work_id.as_ref() == Some(&target_work_id)
                    && r.current_rating100 == Some(100)
                    && r.work_version.as_ref() == Some(&committed_ver)
            })
    })
    .await;
    assert_ne!(initial_search_row_ver.as_ref(), Some(&committed_ver));
    assert!(search_updated.search.is_active);

    // Reuse original menu after real commit -> Rust uses fresh OCC + previous rating for undo!
    wait_json_stream(&mut v1_states, |s: &ViewSnapshot| {
        s.rows.iter().any(|r| {
            r.row_id == target.row_id
                && r.work_version.as_ref() == Some(&committed_ver)
                && r.current_rating100 == Some(100)
        })
    })
    .await;
    coord
        .dispatch_view_row_action_in_pane(
            v1_pane.clone(),
            target,
            "work.rate".into(),
            "cmd-row-rate-4".into(),
            Some(r#"{"stars":4}"#.into()),
        )
        .await
        .expect("retained menu with fresh OCC");
    let (_, second) = wait_json_stream(&mut ac_states, |s: &ActionCenterSnapshot| {
        s.commands
            .get("cmd-row-rate-4")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let record = &second.commands["cmd-row-rate-4"];
    assert_eq!(
        record.frozen.expected_version.as_ref(),
        Some(&committed_ver)
    );
    let CommandStatus::Succeeded { receipt } = &record.status else {
        unreachable!()
    };
    assert_eq!(receipt.new_rating100, Some(80));
    assert_eq!(
        receipt.undo_token.as_ref().unwrap().restore_rating100,
        Some(100)
    );

    // 4. Column pagination while `search.is_active` AND viewport anchor via coordinator!
    coord
        .dispatch_view_json(
            search_pane.clone(),
            serde_json::to_string(&ViewIntent::SetLayout {
                layout: ViewLayout::Column,
            })
            .unwrap(),
        )
        .await
        .expect("switch search pane to Column");
    coord
        .dispatch_view_json(
            search_pane.clone(),
            serde_json::to_string(&ViewIntent::ColumnRequestPage { column_index: 0 }).unwrap(),
        )
        .await
        .expect("ColumnRequestPage while search active");
    let (_, search_page2) = wait_json_stream(&mut search_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && s.rows.len() > 64
    })
    .await;
    assert!(search_page2.rows.len() >= 70);
    coord
        .dispatch_view_json(
            search_pane.clone(),
            serde_json::to_string(&ViewIntent::ColumnRequestPrevPage { column_index: 0 }).unwrap(),
        )
        .await
        .expect("ColumnRequestPrevPage while search active");

    let first_id = search_page2.rows[0].row_id.clone();
    coord
        .view_set_viewport_anchor(
            search_pane.clone(),
            Some(first_id.clone()),
            vec![first_id.clone()],
            Some(37.5),
        )
        .await
        .expect("view_set_viewport_anchor");
    let anchor_val: serde_json::Value = serde_json::from_str(
        &coord
            .view_viewport_anchor_json(search_pane.clone())
            .unwrap()
            .expect("viewport anchor present"),
    )
    .unwrap();
    assert_eq!(
        anchor_val["first_visible_row_id"].as_str(),
        Some(first_id.as_str())
    );
    assert_eq!(anchor_val["pixel_offset"].as_f64(), Some(37.5));

    // 5. Enforce BOTH View AND App read-only permissions on `dispatch_view_row_action_in_pane`!
    let v1_cur_snap: ViewSnapshot =
        serde_json::from_str(&coord.view_snapshot_json(v1_pane.clone()).unwrap()).unwrap();
    let target_ro_work_id = v1_cur_snap
        .rows
        .first()
        .expect("v1 has rows on page 1")
        .row_id
        .clone();
    let rating_before_ro = lib_direct
        .get(target_ro_work_id.clone())
        .await
        .expect("get work before ro test")
        .properties
        .get(RATING100)
        .and_then(|v| v.as_i64());
    coord
        .dispatch_view_json(
            v1_pane.clone(),
            serde_json::to_string(&ViewIntent::SetReadOnlyCeiling { read_only: true }).unwrap(),
        )
        .await
        .expect("set view read-only ceiling");
    let ro_view_err = coord
        .dispatch_view_row_action_in_pane(
            v1_pane.clone(),
            presented(&v1_cur_snap.rows[0]),
            "work.rate".into(),
            "cmd-ro-view-blocked".into(),
            Some("{\"stars\":1}".into()),
        )
        .await
        .expect_err("read-only view on writable app MUST deny dispatch_view_row_action_in_pane");
    assert!(
        matches!(ro_view_err, UiFfiError::PermissionDenied { .. }),
        "expected PermissionDenied for read-only view, got {ro_view_err:?}"
    );
    assert_eq!(
        lib_direct
            .get(target_ro_work_id.clone())
            .await
            .unwrap()
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        rating_before_ro,
        "read-only view denial must perform zero mutations"
    );
    coord
        .dispatch_view_json(
            v1_pane.clone(),
            serde_json::to_string(&ViewIntent::SetReadOnlyCeiling { read_only: false }).unwrap(),
        )
        .await
        .expect("lift view read-only ceiling");

    app.set_read_only_ceiling(true)
        .await
        .expect("set app read-only ceiling");
    let ro_app_err = coord
        .dispatch_view_row_action_in_pane(
            v1_pane.clone(),
            presented(&v1_cur_snap.rows[0]),
            "work.rate".into(),
            "cmd-ro-app-blocked".into(),
            Some("{\"stars\":1}".into()),
        )
        .await
        .expect_err("read-only app MUST deny dispatch_view_row_action_in_pane");
    assert!(
        matches!(ro_app_err, UiFfiError::PermissionDenied { .. }),
        "expected PermissionDenied for read-only app, got {ro_app_err:?}"
    );
    app.set_read_only_ceiling(false)
        .await
        .expect("lift app read-only ceiling");

    // 6. Fresh coordinator commits row actions through its built-in ActionCenter!
    drop(ac_states);
    drop(search_states);
    drop(v2_states);
    drop(v1_states);
    let coord_close = close_coordinator_with_acks(&coord).await;
    assert!(coord_close.clean, "coord close: {coord_close:?}");

    let app_no_ac = TroveUiApp::from_library(library.clone(), "mac-no-ac".into(), None)
        .expect("open app_no_ac");
    let coord_no_ac = app_no_ac
        .open_coordinator(None, None)
        .await
        .expect("open coord_no_ac");
    let _ = coord_no_ac.reconcile_panes_json().await.unwrap();
    coord_no_ac
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::AddViewTab {
                tab_id: "tab-standalone".into(),
                view_id: custom_view_id.clone(),
                title: "Standalone".into(),
                layout: None,
                select: true,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let standalone_pane = serde_json::from_str::<trove_ui::PaneReconcileSummary>(
        &coord_no_ac.reconcile_panes_json().await.unwrap(),
    )
    .unwrap()
    .spawned_view_panes
    .into_iter()
    .next()
    .expect("spawned standalone pane");
    let mut standalone_states = coord_no_ac
        .view_states_json(standalone_pane.clone())
        .expect("standalone states");
    coord_no_ac
        .dispatch_view_json(
            standalone_pane.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .expect("load standalone initial page");
    let (_, standalone_ready) = wait_json_stream(&mut standalone_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    let standalone_row_id = standalone_ready.rows[0].row_id.clone();
    coord_no_ac
        .dispatch_view_row_action_in_pane(
            standalone_pane.clone(),
            presented(&standalone_ready.rows[0]),
            "work.rate".into(),
            "cmd-retained-ac-write".into(),
            Some("{\"stars\":3}".into()),
        )
        .await
        .expect("dispatch_view_row_action_in_pane via coordinator ActionCenter");
    let (_, standalone_after) = wait_json_stream(&mut standalone_states, |s: &ViewSnapshot| {
        s.rows
            .iter()
            .find(|r| r.row_id == standalone_row_id)
            .and_then(|r| r.current_rating100)
            == Some(60)
    })
    .await;
    assert_eq!(
        standalone_after
            .rows
            .iter()
            .find(|r| r.row_id == standalone_row_id)
            .and_then(|r| r.current_rating100),
        Some(60)
    );
    assert_eq!(
        lib_direct
            .get(standalone_row_id.clone())
            .await
            .unwrap()
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(60),
        "coordinator ActionCenter must commit row action on server"
    );
    drop(standalone_states);
    let _ = close_coordinator_with_acks(&coord_no_ac).await;
    let no_ac_close = app_no_ac.close().await;
    assert!(no_ac_close.clean, "app_no_ac close: {no_ac_close:?}");

    let app_close = app.close().await;
    assert!(app_close.clean, "app close: {app_close:?}");
    let lib_close = library.close().await;
    assert_eq!(lib_close.first_error, None);
    drop(lib_direct);
    drop(owner);
    host.close().await.expect("close host");
}

#[tokio::test]
async fn native_pair_single_fetch_zero_rpc_after_revoke_and_integrity_slot_recycle() {
    use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

    let tmp = tempfile::tempdir().expect("tempdir");
    let peer_a_root = tmp.path().join("peer-a");
    let peer_b_root = tmp.path().join("peer-b");
    let local_root = tmp.path().join("local-native");

    // 1. Seed Peer A (behind a request-counting + fault-injecting loopback RPC server) and Peer B.
    let peer_a_host = TroveHost::initialize(host_config(peer_a_root))
        .await
        .expect("init peer A host");
    let peer_b_host = TroveHost::initialize(host_config(peer_b_root))
        .await
        .expect("init peer B host");

    let img_path = tmp.path().join("sample.png");
    let img_bytes = generate_multichunk_png(512, 512, 1);
    std::fs::write(&img_path, &img_bytes).unwrap();
    let manifest_a = peer_a_host
        .files()
        .files()
        .import_file(&img_path)
        .await
        .expect("import image on peer A");
    let peer_a_owner = peer_a_host.files().owner();
    let peer_a_lib = trove_core::library::Library::local(peer_a_owner.clone(), WS_P0);
    let created = peer_a_lib
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::Create {
                temp_id: "img1".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "sample.png".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: manifest_a.hash.clone(),
                    size: manifest_a.size,
                    media_type: "image/png".into(),
                }),
            }],
        )
        .await
        .expect("create image item on peer A");
    let item_id = created.created_items.get("img1").unwrap().clone();

    let peer_a_file_store =
        weft_core::files::FileStore::open(peer_a_host.files().root().join("cas"))
            .expect("open peer A CAS store");
    let fault_a = Arc::new(AtomicU8::new(FAULT_PASS_THROUGH));
    let rpc_count_a = Arc::new(AtomicUsize::new(0));
    let (url_a, stop_a, task_a) = spawn_counted_fault_injecting_loopback_rpc(
        peer_a_owner.clone(),
        Some(peer_a_file_store),
        WS_P0,
        fault_a.clone(),
        Some(rpc_count_a.clone()),
        None,
    )
    .await;
    let fault_b = Arc::new(AtomicU8::new(FAULT_PASS_THROUGH));
    let (url_b, stop_b, task_b) = spawn_counted_fault_injecting_loopback_rpc(
        peer_b_host.files().owner(),
        None,
        WS_P0,
        fault_b.clone(),
        None,
        None,
    )
    .await;

    // 2. Register local pairing pointing to Peer A and open via TroveLibrary::open_existing.
    let token_a = "pair-token-peer-a-0123456789abcdef0123456789abcdef".to_owned();
    let token_b = "pair-token-peer-b-fedcba9876543210fedcba9876543210".to_owned();
    let local_seed_host = TroveHost::initialize(host_config(local_root.clone()))
        .await
        .expect("init local native host");
    let make_pair_req = |base_url: String, token: String, enabled: bool| {
        weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WS_P0.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "pair-single-fetch".into(),
            base_url,
            trusted_cert_pem: String::new(),
            bearer_token: token,
            enabled,
            ssh_loopback: true,
            ..Default::default()
        }
    };
    local_seed_host
        .files()
        .owner()
        .item_pair(make_pair_req(url_a.clone(), token_a.clone(), true))
        .await
        .expect("register peer A pairing");
    local_seed_host.close().await.expect("close seed host");

    let lib = TroveLibrary::open_existing(
        local_root.to_string_lossy().to_string(),
        WS_P0.into(),
        LibraryLocation::Pair {
            pairing_id: "pair-single-fetch".into(),
        },
    )
    .await
    .expect("open_existing paired native library");
    let local_host = lib.native_host().expect("native_host");
    let page = lib.snapshot();
    let entry = page
        .entries
        .iter()
        .find(|e| e.item_id == item_id)
        .expect("find image entry")
        .clone();

    // =========================================================================
    // Part A (P1-1): Repeated FileError::Integrity failures trigger revoke_and_close
    //                and recycle media slots so >5 failures NEVER hit LibraryError::Busy!
    // =========================================================================
    for round in 0..7u32 {
        fault_a.store(FAULT_PASS_THROUGH, Ordering::Release);
        let media = lib
            .open_item(item_id.clone(), manifest_a.hash.clone(), manifest_a.size)
            .await
            .unwrap_or_else(|err| panic!("round {round} open_item must not hit Busy: {err:?}"));
        let read_ok = read_media_slice(&media, 0, 8)
            .await
            .expect("initial read before manifest integrity fault");
        assert_eq!(&read_ok[..], &img_bytes[..8]);

        // Inject tampered manifest identity -> FileClient::manifest returns FileError::Integrity!
        fault_a.store(FAULT_CORRUPT_MANIFEST_IDENTITY, Ordering::Release);
        let err = read_media_slice(&media, 0, 8)
            .await
            .expect_err("manifest integrity tamper must fail read");
        assert_eq!(
            err,
            MediaError::Integrity,
            "FileError::Integrity must preserve MediaError::Integrity (round {round})"
        );
        // Wait for revoke_and_close to settle on the media session WITHOUT caller calling close()!
        let mut states = media.media().states();
        tokio::time::timeout(DEADLINE, async {
            while let Some(Ok(st)) = states.next().await {
                if st.close_result.is_some() {
                    return;
                }
            }
        })
        .await
        .expect("revoke_and_close must close session on Integrity mismatch");
        drop(states);
        // Explicitly do NOT call media.close(); drop handle and keep looping past 5-slot cap!
        drop(media);
    }
    fault_a.store(FAULT_PASS_THROUGH, Ordering::Release);
    let recovered_media = lib
        .open_item(item_id.clone(), manifest_a.hash.clone(), manifest_a.size)
        .await
        .expect("8th open after 7 Integrity revocations must succeed without Busy");
    assert_eq!(
        &read_media_slice(&recovered_media, 0, 8).await.unwrap()[..],
        &img_bytes[..8]
    );

    // =========================================================================
    // Part B (P0-1): Rotating stored pairing A -> B immediately fails live auth
    //                (single fetched record bound both client & expected snapshot).
    // =========================================================================
    local_host
        .files()
        .owner()
        .item_pair(make_pair_req(url_b.clone(), token_b.clone(), true))
        .await
        .expect("rotate pairing A -> B");
    assert!(
        read_media_slice(&recovered_media, 0, 8).await.is_err(),
        "rotating stored pairing A -> B must fail open media handle immediately"
    );
    let _ = recovered_media.close().await;

    // Restore exact Peer A record so we can set up active Image + Thumbnail handles for Part C.
    local_host
        .files()
        .owner()
        .item_pair(make_pair_req(url_a.clone(), token_a.clone(), true))
        .await
        .expect("restore peer A pairing");

    // =========================================================================
    // Part C (P0-2): Disabling local pairing stops ALL remote RPCs across
    //                Image selection, Thumbnail window, and Media reads (ZERO RPCs!).
    // =========================================================================
    let img_orig = lib
        .open_item(item_id.clone(), manifest_a.hash.clone(), manifest_a.size)
        .await
        .expect("open original for image selection");
    let img_sel = lib
        .select_image(img_orig.clone())
        .expect("select_image on paired native library");

    // Disable local pairing while Peer A's bearer token remains 100% valid!
    local_host
        .files()
        .owner()
        .item_pair(make_pair_req(url_a.clone(), token_a.clone(), false))
        .await
        .expect("disable local pairing");

    // Reset remote RPC spy counter to ZERO right after local pairing is disabled!
    rpc_count_a.store(0, Ordering::SeqCst);

    // 1. Image selection `prepare_preview()` MUST fail with PermissionDenied before ANY remote RPC!
    let img_preview_err = img_sel
        .prepare_preview()
        .await
        .err()
        .expect("image prepare_preview must fail after local pairing disable");
    assert_eq!(
        img_preview_err,
        LibraryError::PermissionDenied,
        "image::control::prepare must fail on local pairing check before remote item_get_file_meta"
    );

    // 2. Thumbnail window `set_visible_thumbnails` -> `thumbnails::control::prepare()` MUST fail
    //    the thumbnail row with PermissionDenied before ANY remote RPC!
    let thumb_epoch = lib
        .set_visible_thumbnails(page.revision, vec![entry.clone()])
        .expect("set_visible_thumbnails");
    assert!(thumb_epoch > 0);
    let mut lib_states = lib.states();
    tokio::time::timeout(DEADLINE, async {
        loop {
            let snap = lib.snapshot();
            if snap.thumbnails.visible_epoch == thumb_epoch
                && snap.thumbnails.rows.iter().any(|row| {
                    row.phase == trove_ffi::LibraryThumbnailPhase::Failed
                        && row.error == Some(LibraryError::PermissionDenied)
                })
            {
                return;
            }
            if lib_states.next().await.is_none() {
                panic!("library state stream ended before thumbnail PermissionDenied");
            }
        }
    })
    .await
    .expect("thumbnail row must fail with PermissionDenied on local pairing check");
    drop(lib_states);

    // 3. Library refresh, reopen, and open media read MUST fail closed with ZERO remote RPCs!
    let refresh_err = lib
        .refresh()
        .await
        .expect_err("refresh must fail closed after local pairing disable");
    assert_eq!(refresh_err, LibraryError::PermissionDenied);
    let open_err = lib
        .open_media_target(LibraryMediaOpenTarget {
            item_id: item_id.clone(),
            entry_id: String::new(),
            display_name: "sample.png".into(),
            expected_hash: manifest_a.hash.clone(),
            expected_size: manifest_a.size,
            media_type: "image/png".into(),
        })
        .await
        .err()
        .expect("open_media_target must fail closed after local pairing disable");
    assert_eq!(open_err, LibraryError::PermissionDenied);
    assert!(read_media_slice(&img_orig, 0, 8).await.is_err());

    // Wait briefly so any background thumbnail/image validation tasks settle and verify ZERO RPCs!
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        rpc_count_a.load(Ordering::SeqCst),
        0,
        "ZERO remote RPCs may be sent to Peer A after local pairing is disabled"
    );

    let _ = img_sel.owned_cancel_and_wait().await;
    let _ = lib.close_thumbnails().await;
    let _ = img_orig.close().await;
    let _ = lib.close().await;
    stop_a.cancel();
    stop_b.cancel();
    let _ = task_a.await;
    let _ = task_b.await;
    drop(peer_a_lib);
    drop(peer_a_owner);
    peer_a_host.close().await.expect("close peer A");
    peer_b_host.close().await.expect("close peer B");
}

#[tokio::test]
async fn save_as_ledger_concurrent_editors_and_cross_library_isolation() {
    use std::sync::atomic::{AtomicU8, Ordering};

    let tmp = tempfile::tempdir().expect("tempdir");
    let lib_a_root = tmp.path().join("ledger-lib-a");
    let lib_b_root = tmp.path().join("ledger-lib-b");
    let local_a_root = tmp.path().join("ledger-local-a");

    // 1. Seed Library A behind fault-injecting loopback RPC so Save-As can drop receipts cleanly.
    let remote_a = TroveHost::initialize(host_config(lib_a_root))
        .await
        .expect("init remote A");
    let owner_a = remote_a.files().owner();
    let core_a = trove_core::library::Library::local(owner_a.clone(), WS_P0);
    core_a.catalog().initialize().await.expect("init catalog A");
    core_a
        .view_store()
        .initialize()
        .await
        .expect("init view_store A");
    let mut base_spec = trove_ui::driver::resolve_view_reference(&core_a, "recent_imports")
        .await
        .expect("resolve base view")
        .spec;
    base_spec.name = "Concurrent Source".into();
    let src_created = core_a
        .view_store()
        .create(
            uuid::Uuid::now_v7().to_string(),
            None,
            base_spec.clone(),
            false,
        )
        .await
        .expect("create source view");
    let src_view_id = src_created.created_items[trove_core::library::views::CREATED_VIEW].clone();
    base_spec.name = "Concurrent Source B".into();
    let src_created_b = core_a
        .view_store()
        .create(uuid::Uuid::now_v7().to_string(), None, base_spec, false)
        .await
        .expect("create source view B");
    let src_view_id_b =
        src_created_b.created_items[trove_core::library::views::CREATED_VIEW].clone();

    let fault_a = Arc::new(AtomicU8::new(FAULT_PASS_THROUGH));
    let (url_a, stop_a, task_a) =
        spawn_fault_injecting_loopback_rpc(owner_a.clone(), WS_P0, fault_a.clone()).await;

    let token_a = "ledger-token-a-0123456789abcdef0123456789abcdef0123".to_owned();
    let seed_local_a = TroveHost::initialize(host_config(local_a_root.clone()))
        .await
        .expect("init local A");
    seed_local_a
        .files()
        .owner()
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WS_P0.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "ledger-peer-a".into(),
            base_url: url_a.clone(),
            trusted_cert_pem: String::new(),
            bearer_token: token_a,
            enabled: true,
            ssh_loopback: true,
            ..Default::default()
        })
        .await
        .expect("pair local A");
    seed_local_a.close().await.expect("close seed local A");

    let lib_a = TroveLibrary::open_existing(
        local_a_root.to_string_lossy().to_string(),
        WS_P0.into(),
        LibraryLocation::Pair {
            pairing_id: "ledger-peer-a".into(),
        },
    )
    .await
    .expect("open paired lib A");
    let app_a =
        TroveUiApp::from_library(lib_a.clone(), "node-a".into(), None).expect("create app A");

    // =========================================================================
    // Part A (P1-3): Two concurrent editors on distinct scopes (A -> C1, B -> C2)
    //   plus strict single-flight rejection on the SAME scope!
    //   Settling C1 and closing Editor A late NEVER wipes C2 or resurrects C1!
    // =========================================================================
    let editor_a = app_a
        .open_view_editor(Some(src_view_id.clone()), false)
        .await
        .expect("open editor A");
    let editor_same_scope = app_a
        .open_view_editor(Some(src_view_id.clone()), false)
        .await
        .expect("open editor same scope");
    let editor_b = app_a
        .open_view_editor(Some(src_view_id_b.clone()), false)
        .await
        .expect("open editor B");
    let mut a_states = editor_a.states();
    let mut same_scope_states = editor_same_scope.states();
    let mut b_states = editor_b.states();

    // Editor A issues SaveAs(C1) -> commits on server, drops response -> Unknown (Rust SQLite CAS checkpoint).
    fault_a.store(FAULT_COMMIT_THEN_DROP_NEXT_APPLY, Ordering::Release);
    editor_a
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Concurrent Copy A".into(),
                command_id: Some("cmd-concurrent-c1".into()),
            })
            .unwrap(),
        )
        .await
        .expect("editor A SaveAs C1");
    let _ = wait_envelope(&mut a_states, |s: &ViewEditorSnapshot| {
        s.pending_save_as
            .as_ref()
            .is_some_and(|p| p.command_id == "cmd-concurrent-c1" && p.awaiting_reconcile)
    })
    .await;

    // Concurrent SaveAs on the EXACT SAME scope MUST be rejected with Conflict by Rust SQLite CAS!
    editor_same_scope
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Blocked Same-Scope Copy".into(),
                command_id: Some("cmd-same-scope-blocked".into()),
            })
            .unwrap(),
        )
        .await
        .expect("dispatch same-scope SaveAs");
    let _ = wait_envelope(&mut same_scope_states, |s: &ViewEditorSnapshot| {
        matches!(
            s.phase,
            ViewEditorPhase::Error { ref error }
                if error.code == trove_ui::UiErrorCode::Conflict
        )
    })
    .await;
    drop(same_scope_states);
    let _ = editor_same_scope.close().await;

    // Editor B concurrently issues SaveAs(C2) on its own scope -> commits, drops -> Unknown.
    fault_a.store(FAULT_COMMIT_THEN_DROP_NEXT_APPLY, Ordering::Release);
    editor_b
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Concurrent Copy B".into(),
                command_id: Some("cmd-concurrent-c2".into()),
            })
            .unwrap(),
        )
        .await
        .expect("editor B SaveAs C2");
    let _ = wait_envelope(&mut b_states, |s: &ViewEditorSnapshot| {
        s.pending_save_as
            .as_ref()
            .is_some_and(|p| p.command_id == "cmd-concurrent-c2" && p.awaiting_reconcile)
    })
    .await;

    // Rust DualClassCommandJournal MUST contain BOTH C1 and C2 simultaneously!
    let journal_a = app_a.open_command_journal(None).expect("open journal A");
    let lib_a_identity = app_a.save_as_library_identity();
    let both_json = journal_a
        .load_save_as_ledger_json(lib_a_identity.clone())
        .await
        .expect("load journal ledger with both C1 and C2");
    assert!(both_json.contains("cmd-concurrent-c1"));
    assert!(both_json.contains("cmd-concurrent-c2"));

    // Editor A reconciles C1 -> Saved! Then Editor A closes cleanly.
    editor_a
        .reconcile_pending_save_as()
        .await
        .expect("reconcile C1 on editor A");
    let _ = wait_envelope(&mut a_states, |s: &ViewEditorSnapshot| {
        matches!(s.phase, ViewEditorPhase::Saved) && s.pending_save_as.is_none()
    })
    .await;
    drop(a_states);
    assert!(editor_a.close().await.clean);
    drop(editor_a);

    // After Editor A settled C1 and closed late: C1 MUST NOT be resurrected AND C2 MUST survive!
    let after_a_json = journal_a
        .load_save_as_ledger_json(lib_a_identity.clone())
        .await
        .expect("load journal ledger after A close");
    assert!(
        !after_a_json.contains("cmd-concurrent-c1"),
        "settled C1 must NEVER be resurrected by late close: {after_a_json}"
    );
    assert!(
        after_a_json.contains("cmd-concurrent-c2"),
        "Editor B's unresolved C2 must NOT be wiped by Editor A settling C1: {after_a_json}"
    );

    // Close & drop Editor B; reopen fresh Editor C -> MUST hydrate C2 and reconcile cleanly!
    drop(b_states);
    assert!(editor_b.close().await.clean);
    drop(editor_b);

    let editor_c = app_a
        .open_view_editor(Some(src_view_id_b.clone()), false)
        .await
        .expect("open editor C");
    let hydrated_c: trove_ui::PendingSaveAsCommand = serde_json::from_str(
        &editor_c
            .pending_save_as_json()
            .expect("pending_save_as_json")
            .expect("editor C must hydrate C2"),
    )
    .unwrap();
    assert_eq!(hydrated_c.command_id, "cmd-concurrent-c2");
    let mut c_states = editor_c.states();
    editor_c
        .reconcile_pending_save_as()
        .await
        .expect("reconcile C2 on editor C");
    let _ = wait_envelope(&mut c_states, |s: &ViewEditorSnapshot| {
        matches!(s.phase, ViewEditorPhase::Saved) && s.pending_save_as.is_none()
    })
    .await;
    drop(c_states);
    let _ = editor_c.close().await;

    // Verify strictly ONE Copy A and strictly ONE Copy B exist in Library A!
    let views_a = trove_ui::driver::list_persisted_views(&core_a)
        .await
        .expect("list views A");
    assert_eq!(
        views_a
            .iter()
            .filter(|v| v.spec.name == "Concurrent Copy A")
            .count(),
        1
    );
    assert_eq!(
        views_a
            .iter()
            .filter(|v| v.spec.name == "Concurrent Copy B")
            .count(),
        1
    );

    // =========================================================================
    // Part B (P1-4): Independent Library B with SAME workspace name ("ws-p0")
    //   has a distinct `save_as_library_identity` and NEVER hydrates Library A's pending command!
    // =========================================================================
    let draft_editor_a = app_a
        .open_view_editor(None, false)
        .await
        .expect("open fresh draft editor on A");
    let mut draft_a_states = draft_editor_a.states();
    fault_a.store(FAULT_COMMIT_THEN_DROP_NEXT_APPLY, Ordering::Release);
    draft_editor_a
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "Lib A Foreign Draft".into(),
                command_id: Some("cmd-lib-a-foreign-draft".into()),
            })
            .unwrap(),
        )
        .await
        .expect("draft SaveAs on A");
    let _ = wait_envelope(&mut draft_a_states, |s: &ViewEditorSnapshot| {
        s.pending_save_as
            .as_ref()
            .is_some_and(|p| p.command_id == "cmd-lib-a-foreign-draft" && p.awaiting_reconcile)
    })
    .await;
    let exported_from_a = journal_a
        .load_save_as_ledger_json(lib_a_identity.clone())
        .await
        .expect("load ledger from A");
    assert!(exported_from_a.contains("cmd-lib-a-foreign-draft"));
    drop(draft_a_states);
    let _ = draft_editor_a.close().await;

    // Open completely independent local Library B with the EXACT same workspace name (`WS_P0`)!
    let lib_b =
        TroveLibrary::initialize_local(lib_b_root.to_string_lossy().to_string(), WS_P0.into())
            .await
            .expect("initialize independent library B");
    let host_b = lib_b.native_host().expect("host B");
    let core_b = trove_core::library::Library::local(host_b.files().owner(), WS_P0);
    core_b.catalog().initialize().await.expect("init catalog B");
    core_b
        .view_store()
        .initialize()
        .await
        .expect("init view_store B");
    let app_b = TroveUiApp::from_library(lib_b.clone(), "node-a".into(), None)
        .expect("create app B with identical workspace & node_id");
    assert_ne!(
        app_b.save_as_library_identity(),
        lib_a_identity,
        "independent Library B must have a distinct save_as_library_identity"
    );
    let draft_editor_b = app_b
        .open_view_editor(None, false)
        .await
        .expect("open draft editor on B");
    assert!(
        draft_editor_b
            .pending_save_as_json()
            .expect("pending_save_as_json on B")
            .is_none(),
        "Library B must NOT hydrate any foreign pending Save-As command"
    );
    let _ = draft_editor_b.close().await;
    let views_b = trove_ui::driver::list_persisted_views(&core_b)
        .await
        .expect("list views B");
    assert!(
        views_b.is_empty(),
        "Library B must have ZERO views created from Library A's ledger"
    );

    let _ = app_b.close().await;
    let _ = lib_b.close().await;
    let _ = app_a.close().await;
    let _ = lib_a.close().await;
    stop_a.cancel();
    let _ = task_a.await;
    drop(core_a);
    drop(owner_a);
    remote_a.close().await.expect("close remote A");
}

#[tokio::test]
async fn daemon_session_grants_are_owned_by_one_library_and_drained_on_failure() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(host_config(dir.path().join("daemon")))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    let local = Library::local(host.files().owner(), WS_P0);
    local.catalog().initialize().await.unwrap();
    local.view_store().initialize().await.unwrap();
    drop(local);
    let connect = |platform: &Path, cache: &str, grant| {
        TroveLibrary::connect_daemon(
            platform.to_str().unwrap().into(),
            Some(endpoints.management.to_str().unwrap().into()),
            WS_P0.into(),
            grant,
            dir.path().join(cache).to_str().unwrap().into(),
            LibraryLocation::Local,
        )
    };
    let external = host.grant_file_workspace(WS_P0).unwrap();
    let borrowed = connect(&endpoints.platform, "borrowed", Some(external.clone()))
        .await
        .unwrap();
    let first = connect(&endpoints.platform, "first", None).await.unwrap();
    let other = connect(&endpoints.platform, "other", None).await.unwrap();
    let (a, b) = tokio::join!(first.close(), first.close());
    assert_eq!(a.first_error, None);
    assert_eq!(b.first_error, None);
    assert!(a.cache_closed && a.client_local_drained && a.host_closed.is_none());
    borrowed.refresh().await.unwrap();
    other.refresh().await.unwrap();
    assert_eq!(borrowed.close().await.first_error, None);
    assert!(host.revoke_file_grant(&external));
    assert_eq!(other.close().await.first_error, None);
    assert_eq!(host.revoke_file_workspace(WS_P0), 0);

    std::fs::write(dir.path().join("bad-cache"), b"not a directory").unwrap();
    assert!(
        connect(&endpoints.platform, "bad-cache", None)
            .await
            .is_err()
    );
    assert_eq!(host.revoke_file_workspace(WS_P0), 0);
    assert!(
        connect(&dir.path().join("missing.sock"), "first", None)
            .await
            .is_err()
    );
    assert_eq!(host.revoke_file_workspace(WS_P0), 0);

    let reopened = connect(&endpoints.platform, "first", None).await.unwrap();
    assert_eq!(host.revoke_file_workspace(WS_P0), 1);
    assert_eq!(
        reopened.refresh().await,
        Err(LibraryError::PermissionDenied)
    );
    assert_eq!(reopened.close().await.first_error, None);

    // A dropped FFI handle must also release the last available slot.
    for _ in 0..1023 {
        host.grant_file_workspace(WS_OTHER).unwrap();
    }
    let abandoned = connect(&endpoints.platform, "first", None).await.unwrap();
    assert!(host.grant_file_workspace(WS_P0).is_err());
    drop(abandoned);
    let stale = tokio::time::timeout(DEADLINE, async {
        loop {
            match connect(&endpoints.platform, "stale", None).await {
                Err(LibraryError::Busy) => tokio::time::sleep(Duration::from_millis(10)).await,
                other => break other.unwrap(),
            }
        }
    })
    .await
    .unwrap();
    let db_path = dir.path().join("restart-journal.sqlite");
    let app = TroveUiApp::from_library(
        stale.clone(),
        "mac".into(),
        Some(db_path.to_string_lossy().into_owned()),
    )
    .unwrap();
    let lib_id = app.save_as_library_identity();
    let journal = app.open_command_journal(None).unwrap();
    let spec = trove_core::library::views::presets::app_builtin_views_with_refs(
        &trove_core::library::views::presets::AppBuiltinMountRefs::default(),
        trove_ui::driver::CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
    )
    .into_iter()
    .next()
    .unwrap()
    .spec;
    let ticket = journal
        .prepare_save_as_checkpoint_json(
            lib_id.clone(),
            "tok-restart".into(),
            serde_json::to_string(&trove_ui::PendingSaveAsKey::new(WS_P0, None)).unwrap(),
            serde_json::to_string(&trove_ui::PendingSaveAsCommand {
                command_id: "pending-restart".into(),
                source_item_id: None,
                new_name: "Copy".into(),
                spec,
                awaiting_reconcile: true,
                reason: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    journal
        .commit_save_as_checkpoint_json(ticket)
        .await
        .unwrap();
    let checkpoint = journal
        .load_save_as_ledger_json(lib_id.clone())
        .await
        .unwrap();
    host.close().await.unwrap();
    drop(host);

    let restarted = TroveHost::open(host_config(dir.path().join("daemon")))
        .await
        .unwrap();
    let fresh_endpoints = restarted.listen().unwrap();
    assert_eq!(endpoints.management, fresh_endpoints.management);
    let fresh = connect(&fresh_endpoints.platform, "fresh", None)
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, async {
        let mut states = stale.states();
        while !states.next().await.unwrap().unwrap().closed {}
    })
    .await
    .expect("old daemon watch must terminate");
    assert!(stale.snapshot().error.is_some());
    assert!(matches!(
        app.open_command_journal(None),
        Err(UiFfiError::Closed)
    ));
    drop(journal);
    assert!(app.close().await.clean);
    let report = stale.close().await;
    assert!(report.cache_closed && report.client_local_drained);
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    let reconnected = TroveUiApp::from_library(
        fresh.clone(),
        "mac".into(),
        Some(db_path.to_string_lossy().into_owned()),
    )
    .unwrap();
    let reconnected_journal = reconnected.open_command_journal(None).unwrap();
    assert_eq!(
        reconnected_journal
            .load_save_as_ledger_json(reconnected.save_as_library_identity())
            .await
            .unwrap(),
        checkpoint
    );
    drop(reconnected_journal);
    assert!(reconnected.close().await.clean);
    fresh.refresh().await.unwrap();
    assert_eq!(fresh.close().await.first_error, None);
    assert_eq!(restarted.revoke_file_workspace(WS_P0), 0);
    restarted.close().await.unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InterruptedRead {
    Cover,
    TwoCovers,
    Foreground,
    Mixed,
    BackendCleanup,
    Revoked,
    RevokedPreflight,
    RevokedForeground,
    PendingProof,
    ConfirmedOrdinaryClose,
    RevokedManifest,
    UnboundManifest,
    RevokedPage,
    MissingItem,
    StaleItem,
    RevokedWatch,
    OrdinaryClose,
}

#[tokio::test]
async fn daemon_interrupted_cover_read_preserves_errors_for_manual_reconnect() {
    for case in [
        InterruptedRead::Cover,
        InterruptedRead::TwoCovers,
        InterruptedRead::MissingItem,
        InterruptedRead::StaleItem,
    ] {
        let report = interrupt_daemon_read(case).await;
        assert!(report.interrupted_cover_reads_only, "{case:?}: {report:?}");
    }
}

#[tokio::test]
async fn daemon_interrupted_cover_read_rejects_other_failures_and_ordinary_close() {
    for case in [
        InterruptedRead::Foreground,
        InterruptedRead::Mixed,
        InterruptedRead::BackendCleanup,
        InterruptedRead::Revoked,
        InterruptedRead::OrdinaryClose,
    ] {
        let report = interrupt_daemon_read(case).await;
        assert!(!report.interrupted_cover_reads_only, "{case:?}: {report:?}");
    }
}

#[tokio::test]
async fn daemon_interrupted_cover_read_rejects_revoked_preflight_before_watch_loss() {
    let report = interrupt_daemon_read(InterruptedRead::RevokedPreflight).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_rejects_revoked_foreground_before_watch_loss() {
    let report = interrupt_daemon_read(InterruptedRead::RevokedForeground).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_ordinary_close_preserves_media_after_denial() {
    let report = interrupt_daemon_read(InterruptedRead::ConfirmedOrdinaryClose).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_close_cancels_pending_workspace_proof() {
    let report = interrupt_daemon_read(InterruptedRead::PendingProof).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_rejects_revoked_manifest_before_watch_loss() {
    let report = interrupt_daemon_read(InterruptedRead::RevokedManifest).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_rejects_revoked_page_before_watch_loss() {
    let report = interrupt_daemon_read(InterruptedRead::RevokedPage).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_distinguishes_unbound_manifest_before_watch_loss() {
    let report = interrupt_daemon_read(InterruptedRead::UnboundManifest).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

#[tokio::test]
async fn daemon_interrupted_cover_read_preserves_watch_denial_while_draining_and_closed() {
    let report = interrupt_daemon_read(InterruptedRead::RevokedWatch).await;
    assert!(!report.interrupted_cover_reads_only, "{report:?}");
}

async fn interrupt_daemon_read(case: InterruptedRead) -> LibraryCloseReport {
    use InterruptedRead::*;
    use http_body_util::{BodyExt, Either, StreamBody};
    use hyper::body::Incoming;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(host_config(dir.path().join("daemon")))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    let local = Library::local(host.files().owner(), WS_P0);
    local.catalog().initialize().await.unwrap();
    local.view_store().initialize().await.unwrap();

    // Reset just the in-flight authorization stream first. Dropping the shared
    // connection immediately could let watch cancellation win the read race.
    let proxy = dir.path().join("cover.sock");
    let listener = tokio::net::UnixListener::bind(&proxy).unwrap();
    let interrupt = Arc::new(AtomicBool::new(false));
    let armed = interrupt.clone();
    let pause_rpc = Arc::new(AtomicBool::new(false));
    let armed_rpc = pause_rpc.clone();
    let denied = matches!(
        case,
        RevokedPreflight | RevokedForeground | RevokedManifest | RevokedPage
    );
    let observe = denied || matches!(case, MissingItem | StaleItem | UnboundManifest);
    let manual = matches!(case, PendingProof | ConfirmedOrdinaryClose);
    let gate_watch = observe || manual;
    let watch = Arc::new(WatchGate::default());
    let freeze = watch.clone();
    let rpc_gate = Arc::new(WatchGate::default());
    let barrier = rpc_gate.clone();
    let platform = endpoints.platform.clone();
    let task = tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let upstream = tokio::net::UnixStream::connect(platform).await.unwrap();
        let (sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(upstream))
                .await
                .unwrap();
        let service = hyper::service::service_fn(move |request: http::Request<Incoming>| {
            let mut sender = sender.clone();
            let is_watch = request.uri().path() == "/weft.items.v1.ItemService/Watch";
            let freeze = freeze.clone();
            let barrier = barrier.clone();
            let manifest = request
                .uri()
                .path()
                .ends_with("/weft.files.v1.FileService/Manifest");
            let reset = manifest && armed.swap(false, Ordering::AcqRel);
            let gated_rpc = if case == PendingProof {
                request.uri().path() == "/weft.items.v1.ItemService/State"
            } else {
                manifest
            };
            let pause = gated_rpc && armed_rpc.swap(false, Ordering::AcqRel);
            async move {
                if reset {
                    return Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
                }
                if pause {
                    barrier.ready.notify_one();
                    barrier.release.cancelled().await;
                }
                let response = sender
                    .send_request(request)
                    .await
                    .map_err(std::io::Error::other)?;
                Ok(response.map(move |body| {
                    if !is_watch || !gate_watch {
                        return Either::Left(body);
                    }
                    // Stop forwarding the established Watch before changing the grant.
                    // Only the downstream UDS disconnect can then terminate this stream.
                    Either::Right(StreamBody::new(futures::stream::unfold(
                        (body, freeze),
                        |(mut body, freeze)| async move {
                            tokio::select! {
                                biased;
                                _ = freeze.release.cancelled() => {
                                    freeze.ready.notify_one();
                                    std::future::pending().await
                                }
                                frame = body.frame() => frame.map(|frame| (frame, (body, freeze))),
                            }
                        },
                    )))
                }))
            }
        });
        let server = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
        tokio::select! {
            _ = connection => panic!("upstream closed before interruption"),
            _ = server.serve_connection(TokioIo::new(client), service) => panic!("proxy closed early"),
        }
    });

    let library = TroveLibrary::connect_daemon(
        proxy.to_str().unwrap().into(),
        Some(endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        None,
        dir.path().join("cache").to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let mut states = library.states();
    let png = generate_real_png(24, 24);
    let (item_id, file) = seed_file_item(
        &host,
        &local,
        dir.path(),
        "p0:cover",
        "cover.png",
        &png,
        "image/png",
    )
    .await;
    drop(local);
    let mut observed = Vec::new();
    tokio::time::timeout(DEADLINE, async {
        loop {
            let view = states.next().await.unwrap().unwrap();
            if !view.loading && view.entries.iter().any(|row| row.item_id == item_id) {
                break;
            }
        }
        let target = LibraryMediaOpenTarget {
            item_id,
            entry_id: String::new(),
            display_name: "cover.png".into(),
            expected_hash: file.hash,
            expected_size: file.size,
            media_type: file.media_type,
        };
        // Keep the foreground selection and its full PNG buffer alive until Swift's
        // closing observation point. The interrupted cover owns a separate session.
        let displayed = if gate_watch {
            let original = library.open_media_target(target.clone()).await.unwrap();
            let source = original.media();
            let read = source
                .read_at(
                    source.snapshot().generation,
                    0,
                    png.len() as u32,
                    WorkPriority::Visible,
                )
                .unwrap();
            let buffer = read.wait().await.unwrap();
            let mut bytes = vec![0; png.len()];
            buffer.copy_into(&mut bytes).unwrap();
            assert_eq!(bytes, png);
            let selection = library.select_image(original.clone()).unwrap();
            assert_eq!(selection.snapshot().phase, LibraryImagePhase::Selected);
            Some((original, selection, buffer))
        } else {
            None
        };
        let mut expected = MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..Default::default()
        };
        if matches!(case, TwoCovers | Mixed) {
            // Force pruning before the second open. The final worker must
            // preserve this first report without claiming it twice.
            let first = library.open_thumbnail_target(target.clone()).await.unwrap();
            interrupt.store(true, Ordering::Release);
            assert_eq!(read_media_slice(&first, 0, 8).await, Err(MediaError::Io));
            assert_eq!(first.media().close().await.unwrap(), expected);
        }
        let media = if matches!(case, Foreground | Mixed) {
            library.open_media_target(target.clone()).await.unwrap()
        } else {
            library.open_thumbnail_target(target.clone()).await.unwrap()
        };
        let session = media.media();
        // Hold one real allocation across the watch failure to observe closing
        // without relying on a delay between the two terminal snapshots.
        let held = if case == RevokedWatch {
            let read = session
                .read_at(session.snapshot().generation, 0, 8, WorkPriority::Visible)
                .unwrap();
            Some(read.wait().await.unwrap())
        } else {
            None
        };
        if case == Revoked {
            assert_eq!(host.revoke_file_workspace(WS_P0), 1);
        } else {
            interrupt.store(true, Ordering::Release);
        }
        let _backend = (case == BackendCleanup).then(|| session.attach_backend().unwrap());
        assert_eq!(read_media_slice(&media, 0, 8).await, Err(MediaError::Io));
        assert!(!interrupt.load(Ordering::Acquire));
        if case == BackendCleanup {
            let request = session.command(MediaCommand::Close).unwrap();
            session
                .report_backend(BackendReport {
                    sequence: request.sequence,
                    generation: request.generation,
                    event: BackendEvent::Closed {
                        result: expected.clone(),
                    },
                })
                .unwrap();
            expected.cleanup_errors.push(MediaError::Io);
        }
        if gate_watch {
            assert_eq!(session.close().await.unwrap(), expected);
            watch.release.cancel();
            watch.ready.notified().await;
        }
        if case == PendingProof {
            assert_eq!(host.revoke_file_workspace(WS_P0), 1);
            pause_rpc.store(true, Ordering::Release);
            let (open, ()) = tokio::join!(library.open_thumbnail_target(target.clone()), async {
                rpc_gate.ready.notified().await;
                assert!(!library.snapshot().closing);
                library.begin_close();
            });
            // The probe has no response. Close must interrupt it without changing
            // the caller's preflight error or claiming a workspace denial.
            assert_eq!(open.err(), Some(LibraryError::PermissionDenied));
            rpc_gate.release.cancel();
        }
        if case == ConfirmedOrdinaryClose {
            assert_eq!(host.revoke_file_workspace(WS_P0), 1);
            let open = library.open_thumbnail_target(target.clone()).await;
            assert_eq!(open.err(), Some(LibraryError::PermissionDenied));
            assert!(!library.snapshot().closing);
            library.begin_close();
        }
        if observe {
            let mut next = target;
            let error = match case {
                RevokedManifest | UnboundManifest => {
                    let local = Library::local(host.files().owner(), WS_P0);
                    if case == UnboundManifest {
                        let (id, file) = seed_file_item(
                            &host,
                            &local,
                            dir.path(),
                            "p0:other",
                            "other.png",
                            &generate_real_png(32, 32),
                            "image/png",
                        )
                        .await;
                        next.item_id = id;
                        next.expected_hash = file.hash;
                        next.expected_size = file.size;
                    }
                    let item = next.item_id.clone();
                    pause_rpc.store(true, Ordering::Release);
                    let (open, ()) = tokio::join!(library.open_thumbnail_target(next), async {
                        // Item lookup succeeded. Change only the intended authorization
                        // before the daemon receives the real Manifest request.
                        rpc_gate.ready.notified().await;
                        if case == UnboundManifest {
                            local
                                .apply(
                                    "p0:unbind".into(),
                                    None,
                                    vec![ItemMutation::Delete {
                                        item: ItemRef::Id(item),
                                    }],
                                )
                                .await
                                .unwrap();
                        } else {
                            assert_eq!(host.revoke_file_workspace(WS_P0), 1);
                        }
                        rpc_gate.release.cancel();
                    });
                    open.err()
                }
                MissingItem => {
                    next.item_id = uuid::Uuid::now_v7().to_string();
                    library.open_thumbnail_target(next).await.err()
                }
                StaleItem => {
                    next.expected_size += 1;
                    library.open_thumbnail_target(next).await.err()
                }
                RevokedPage => {
                    assert_eq!(host.revoke_file_workspace(WS_P0), 1);
                    library.refresh().await.err()
                }
                RevokedForeground => {
                    assert_eq!(host.revoke_file_workspace(WS_P0), 1);
                    library.open_media_target(next).await.err()
                }
                RevokedPreflight => {
                    assert_eq!(host.revoke_file_workspace(WS_P0), 1);
                    library.open_thumbnail_target(next).await.err()
                }
                _ => unreachable!(),
            };
            assert!(!pause_rpc.load(Ordering::Acquire));
            let expected_error = match case {
                MissingItem => LibraryError::NotFound,
                StaleItem => LibraryError::VersionChanged,
                _ => LibraryError::PermissionDenied,
            };
            assert_eq!(error, Some(expected_error), "{case:?}");
            assert!(!library.snapshot().closing);
            let (original, selection, _) = displayed.as_ref().unwrap();
            assert_eq!(selection.snapshot().phase, LibraryImagePhase::Selected);
            if case == UnboundManifest {
                assert_eq!(read_media_slice(original, 0, 8).await.unwrap(), &png[..8]);
            }
        }
        if case == RevokedWatch {
            assert_eq!(host.revoke_file_workspace(WS_P0), 1);
            while !states.next().await.unwrap().unwrap().closing {}
            let closing = library.snapshot();
            assert!(closing.closing && !closing.closed);
            assert_eq!(closing.error, Some(LibraryError::PermissionDenied));
            assert!(session.snapshot().close_result.is_none());
            assert_eq!(library.refresh().await, Err(LibraryError::Closed));
            drop(held);
        }
        if case == OrdinaryClose {
            library.begin_close();
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        if let Some((original, selection, buffer)) = displayed {
            let closing = loop {
                let view = states.next().await.unwrap().unwrap();
                if view.closing {
                    break view;
                }
            };
            assert!(!closing.closed);
            assert!(original.media().snapshot().close_result.is_none());
            let late = library.states().next().await.unwrap().unwrap();
            let snapshot = library.snapshot();
            assert!(late.closing && !late.closed && snapshot.closing && !snapshot.closed);
            let errors = [closing.error, late.error, snapshot.error];
            if manual {
                assert_eq!(errors, [None; 3]);
            } else {
                observed.extend(errors);
            }
            drop(buffer);
            while !states.next().await.unwrap().unwrap().closed {}
            assert_eq!(selection.snapshot().phase, LibraryImagePhase::Closed);
            let child = selection.owned_cancel_and_wait().await;
            assert!(child.operation_settled && child.media_drained);
            assert_eq!(child.first_error, None);
            assert!(child.cleanup_errors.is_empty());
            original.close().await.unwrap();
        } else {
            while !states.next().await.unwrap().unwrap().closed {}
        }
        let closed = library.snapshot();
        assert!(closed.closing && closed.closed);
        if case != OrdinaryClose {
            let late = library.states().next().await.unwrap().unwrap();
            assert!(late.closing && late.closed);
            observed.extend([closed.error, late.error]);
        }
        assert_eq!(session.close().await.unwrap(), expected);
    })
    .await
    .expect("cover and watch must settle");
    let report = library.close().await;
    assert_eq!(library.close().await, report);
    assert_eq!(host.revoke_file_workspace(WS_P0), 0);
    host.close().await.unwrap();
    assert_eq!(report.first_error, Some(LibraryError::Media));
    let cleanup = if matches!(case, TwoCovers | Mixed | BackendCleanup) {
        vec![LibraryError::Media]
    } else {
        Vec::new()
    };
    assert_eq!(report.cleanup_errors, cleanup, "{case:?}");
    assert!(!report.media_drained && report.cache_closed && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged && report.host_closed.is_none());
    // Check the UI observations only after verifying the original drain contract.
    if observe {
        assert_eq!(
            report.interrupted_cover_reads_only,
            matches!(case, MissingItem | StaleItem)
        );
    }
    let terminal = if denied || case == RevokedWatch {
        LibraryError::PermissionDenied
    } else if manual {
        LibraryError::Media
    } else {
        LibraryError::Unavailable
    };
    let count = if observe {
        5
    } else if case == OrdinaryClose {
        0
    } else {
        2
    };
    assert_eq!(
        observed,
        vec![Some(terminal); count],
        "{case:?}: closing stream, late stream, snapshot, then closed snapshot and late stream"
    );
    report
}

#[tokio::test]
async fn daemon_shutdown_during_warm_cover_reads_preserves_manual_reconnect() {
    tokio::time::timeout(DEADLINE, shutdown_during_warm_cover_reads(false))
        .await
        .expect("cooperative shutdown must drain both warm covers");
}

#[tokio::test]
async fn daemon_shutdown_during_warm_cover_reads_rejects_prior_revocation() {
    tokio::time::timeout(DEADLINE, shutdown_during_warm_cover_reads(true))
        .await
        .expect("revocation and shutdown must drain both warm covers");
}

async fn shutdown_during_warm_cover_reads(revoke_first: bool) {
    use tokio::sync::oneshot;

    async fn read_until_interrupted(
        cover: &TroveLibraryMedia,
        started: oneshot::Sender<()>,
    ) -> MediaError {
        let mut started = Some(started);
        loop {
            match read_media_slice(cover, 0, 8).await {
                Ok(bytes) => {
                    assert_eq!(bytes.as_slice(), b"\x89PNG\r\n\x1a\n");
                    if let Some(started) = started.take() {
                        started.send(()).unwrap();
                    }
                }
                Err(error) => return error,
            }
        }
    }

    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(host_config(dir.path().join("daemon")))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    let local = Library::local(host.files().owner(), WS_P0);
    local.catalog().initialize().await.unwrap();
    local.view_store().initialize().await.unwrap();
    let library = TroveLibrary::connect_daemon(
        endpoints.platform.to_str().unwrap().into(),
        Some(endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        None,
        dir.path().join("cache").to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let mut states = library.states();
    let mut covers = Vec::new();
    for size in [24, 32] {
        let name = format!("cover-{size}.png");
        let png = generate_real_png(size, size);
        let (item_id, file) = seed_file_item(
            &host,
            &local,
            dir.path(),
            &format!("p0:warm:{size}"),
            &name,
            &png,
            "image/png",
        )
        .await;
        // Only a live watch can deliver a file created after the initial page.
        loop {
            let view = states.next().await.unwrap().unwrap();
            assert!(!view.closing && view.error.is_none());
            if !view.loading && view.entries.iter().any(|row| row.item_id == item_id) {
                break;
            }
        }
        let cover = library
            .open_thumbnail_target(LibraryMediaOpenTarget {
                item_id,
                entry_id: String::new(),
                display_name: name,
                expected_hash: file.hash,
                expected_size: file.size,
                media_type: file.media_type,
            })
            .await
            .unwrap();
        assert_eq!(read_media_slice(&cover, 0, 8).await.unwrap(), &png[..8]);
        covers.push(cover);
    }
    drop(local);

    // Each loop must complete a second, warm read before shutdown starts.
    let (first, first_started) = oneshot::channel();
    let (second, second_started) = oneshot::channel();
    let (a, b, ()) = tokio::join!(
        read_until_interrupted(&covers[0], first),
        read_until_interrupted(&covers[1], second),
        async {
            tokio::try_join!(first_started, second_started).unwrap();
            if revoke_first {
                assert_eq!(host.revoke_file_workspace(WS_P0), 1);
            } else {
                host.close().await.unwrap();
            }
        }
    );
    if revoke_first {
        // Both reads have observed the denial while the host was still live.
        host.close().await.unwrap();
    }
    assert_eq!((a, b), (MediaError::Io, MediaError::Io));

    // Keep both handles alive and observe watch termination before calling close.
    while !states.next().await.unwrap().unwrap().closed {}
    let terminal = library.snapshot().error;
    assert!(terminal.is_some());
    if !revoke_first {
        assert_eq!(terminal, Some(LibraryError::Unavailable));
    }
    assert!(states.next().await.is_none());
    for cover in &covers {
        let session = cover.media();
        let snapshot = session.snapshot();
        assert_eq!(snapshot.phase, MediaPhase::Closed);
        assert_eq!(snapshot.budget.in_flight, 0);
        assert_eq!(snapshot.budget.resources, 0);
        let expected = MediaCloseResult {
            first_error: Some(MediaError::Io),
            ..Default::default()
        };
        assert_eq!(snapshot.close_result.as_ref(), Some(&expected));
        assert_eq!(session.close().await.unwrap(), expected);
    }
    let report = library.close().await;
    assert_eq!(library.close().await, report);
    assert_eq!(report.first_error, Some(LibraryError::Media));
    assert_eq!(report.cleanup_errors, [LibraryError::Media]);
    assert!(!report.media_drained && report.cache_closed && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged && report.host_closed.is_none());
    assert!(report.capture.is_none());
    assert_eq!(
        report.interrupted_cover_reads_only, !revoke_first,
        "revoke_first={revoke_first}, watch={terminal:?}, close={report:?}"
    );
}

#[tokio::test]
async fn daemon_session_grants_drain_after_established_platform_watch_disconnects() {
    disconnect_established_platform_watch(false).await;
}

#[tokio::test]
async fn daemon_session_grants_drain_selected_image_after_platform_watch_disconnects() {
    disconnect_established_platform_watch(true).await;
}

async fn disconnect_established_platform_watch(select_image: bool) {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(host_config(dir.path().join("daemon")))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    let local = Library::local(host.files().owner(), WS_P0);
    local.catalog().initialize().await.unwrap();
    local.view_store().initialize().await.unwrap();

    let proxy = dir.path().join("watch.sock");
    let (stop, task) = spawn_fault_injecting_uds_proxy(
        proxy.clone(),
        endpoints.platform.clone(),
        Arc::new(std::sync::atomic::AtomicU8::new(UDS_FAULT_PASS_THROUGH)),
    )
    .await;
    let library = TroveLibrary::connect_daemon(
        proxy.to_str().unwrap().into(),
        Some(endpoints.management.to_str().unwrap().into()),
        WS_P0.into(),
        None,
        dir.path().join("cache").to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let mut states = library.states();

    // The initial page is a unary read. Only a live watch can deliver this later change.
    let (marker, image) = if select_image {
        let bytes = generate_real_png(24, 24);
        let (id, file) = seed_file_item(
            &host,
            &local,
            dir.path(),
            "p0:watch",
            "marker.png",
            &bytes,
            "image/png",
        )
        .await;
        (id, Some((file, bytes)))
    } else {
        let created = local
            .apply(
                "p0:watch".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "marker".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "marker".into(),
                    properties: ItemProperties::new(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        (created.created_items["marker"].clone(), None)
    };
    drop(local);
    tokio::time::timeout(DEADLINE, async {
        loop {
            let view = states.next().await.unwrap().unwrap();
            assert!(!view.closing && view.error.is_none());
            if !view.loading && view.entries.iter().any(|row| row.item_id == marker) {
                break;
            }
        }
        // Keep both handles alive. Dropping the original starts its media close.
        let selected = if let Some((file, bytes)) = image {
            let original = library
                .open_item(marker, file.hash, file.size)
                .await
                .unwrap();
            assert_eq!(
                read_media_slice(&original, 0, bytes.len() as u32)
                    .await
                    .unwrap(),
                bytes
            );
            let selection = library.select_image(original.clone()).unwrap();
            let view = selection.snapshot();
            assert_eq!(view.phase, LibraryImagePhase::Selected);
            assert_eq!(view.error, None);
            Some((selection, original))
        } else {
            None
        };
        stop.cancel();
        task.await.unwrap();
        loop {
            let view = states.next().await.unwrap().unwrap();
            if view.closed {
                assert_eq!(view.error, Some(LibraryError::Unavailable));
                break;
            }
        }
        assert!(states.next().await.is_none());
        if let Some((selection, original)) = selected {
            assert_eq!(selection.snapshot().phase, LibraryImagePhase::Closed);
            let child = selection.owned_cancel_and_wait().await;
            assert!(child.operation_settled && child.media_drained);
            assert_eq!(child.first_error, None);
            assert!(child.cleanup_errors.is_empty());
            assert!(original.media().snapshot().close_result.is_some());
            original.close().await.unwrap();
        }
    })
    .await
    .expect("the platform watch must deliver the change and terminate on disconnect");
    let report = library.close().await;
    assert_eq!(library.close().await, report);
    assert_eq!(host.revoke_file_workspace(WS_P0), 0);
    host.close().await.unwrap();
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    assert!(!report.interrupted_cover_reads_only);
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
}

#[tokio::test]
async fn daemon_session_grants_allow_close_and_reconnect_after_management_stream_loss() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let host = TroveHost::initialize(host_config(dir.path().join("daemon")))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    let local = Library::local(host.files().owner(), WS_P0);
    local.catalog().initialize().await.unwrap();
    local.view_store().initialize().await.unwrap();
    drop(local);

    let proxy = dir.path().join("lease.sock");
    let (stop, task) = spawn_fault_injecting_uds_proxy(
        proxy.clone(),
        endpoints.management.clone(),
        Arc::new(std::sync::atomic::AtomicU8::new(UDS_FAULT_PASS_THROUGH)),
    )
    .await;
    let connect = |management: &Path| {
        TroveLibrary::connect_daemon(
            endpoints.platform.to_str().unwrap().into(),
            Some(management.to_str().unwrap().into()),
            WS_P0.into(),
            None,
            dir.path().join("cache").to_str().unwrap().into(),
            LibraryLocation::Local,
        )
    };
    let library = connect(&proxy).await.unwrap();
    let (probe, _) = trove_host::LocalFileGrantLease::acquire(&proxy, WS_OTHER)
        .await
        .unwrap();

    // Abort established management streams without a graceful daemon shutdown.
    stop.cancel();
    task.await.unwrap();
    assert!(probe.close().await.is_err());
    let report = tokio::time::timeout(DEADLINE, library.close())
        .await
        .expect("local close must finish after losing the lease stream");
    assert!(report.media_drained && report.cache_closed && report.client_local_drained);
    assert!(!report.client_cleanup_acknowledged);
    assert_eq!(report.host_closed, None);
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert_eq!(library.close().await, report);

    let fresh = connect(&endpoints.management).await.unwrap();
    fresh.refresh().await.unwrap();
    assert_eq!(fresh.close().await.first_error, None);
    host.close().await.unwrap();
}

#[tokio::test]
async fn daemon_session_grants_reclaim_capacity_after_disconnect_and_restart() {
    use trove_host::LocalFileGrantLease;
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let root = dir.path().join("daemon");
    let host = TroveHost::initialize(host_config(root.clone()))
        .await
        .unwrap();
    let endpoints = host.listen().unwrap();
    for _ in 0..1023 {
        host.grant_file_workspace(WS_OTHER).unwrap();
    }
    let (lease, old) = LocalFileGrantLease::acquire(&endpoints.management, WS_P0)
        .await
        .unwrap();
    assert!(host.grant_file_workspace(WS_P0).is_err());
    drop(lease);
    tokio::time::timeout(DEADLINE, async {
        while host.grant_file_workspace(WS_P0).is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!host.revoke_file_grant(&old));
    assert_eq!(host.revoke_file_workspace(WS_P0), 1);
    let (live, current) = LocalFileGrantLease::acquire(&endpoints.management, WS_P0)
        .await
        .unwrap();
    assert!(old != current);
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .unwrap()
        .unwrap();
    drop(host);
    let restarted = TroveHost::open(host_config(root)).await.unwrap();
    let endpoints = restarted.listen().unwrap();
    let (new, fresh) = LocalFileGrantLease::acquire(&endpoints.management, WS_P0)
        .await
        .unwrap();
    assert!(current != fresh);
    live.close()
        .await
        .expect("previous daemon acknowledged release");
    assert!(!restarted.revoke_file_grant(&current));
    assert!(restarted.revoke_file_grant(&fresh));
    new.close().await.unwrap();
    restarted.close().await.unwrap();
}

#[tokio::test]
async fn adjacent_image_consumes_real_original_once_and_discards_on_pressure() {
    adjacent_image_sequence(AdjacentCase::Local).await;
}

#[tokio::test]
async fn adjacent_daemon_hit_preserves_the_complete_original() {
    adjacent_image_sequence(AdjacentCase::Daemon).await;
}

#[tokio::test]
async fn adjacent_daemon_revocation_after_probe_denies_the_complete_original() {
    adjacent_image_sequence(AdjacentCase::RevokeAfterProbe).await;
}

enum AdjacentCase {
    Local,
    Daemon,
    RevokeAfterProbe,
}

fn multi_block_png() -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut bytes, 320, 320);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().unwrap();
        let mut pixels = vec![0; 320 * 320 * 4];
        let mut seed = 12345u32;
        for byte in &mut pixels {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            *byte = seed as u8;
        }
        writer.write_image_data(&pixels).unwrap();
    }
    assert!(bytes.len() > weft_media::READ_BLOCK_BYTES);
    bytes
}

async fn adjacent_image_sequence(case: AdjacentCase) {
    let tmp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(host_config(tmp.path().join("adjacent")))
        .await
        .unwrap();
    let direct = Library::local(host.files().owner().clone(), WS_P0);
    direct.catalog().initialize().await.unwrap();
    direct.view_store().initialize().await.unwrap();
    let mut targets = Vec::new();
    let originals = [
        generate_real_png(24, 24),
        multi_block_png(),
        generate_real_png(40, 40),
        generate_real_png(48, 48),
    ];
    for (i, bytes) in originals.iter().enumerate() {
        let name = format!("adjacent-{i}.png");
        let (id, file) = seed_file_item(
            &host,
            &direct,
            tmp.path(),
            &format!("adjacent:{i}"),
            &name,
            bytes,
            "image/png",
        )
        .await;
        targets.push(MediaOpenTarget {
            session_id: "images".into(),
            query_generation: 1,
            row_id: id.clone(),
            title: name,
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: id,
            expected_hash: file.hash,
            expected_size: file.size,
            alias_occurrence: None,
            media_kind: MediaItemKind::Image,
        });
    }
    let (library, grant) = match case {
        AdjacentCase::Local => (
            TroveLibrary::from_host(host.clone(), WS_P0.into(), LibraryLocation::Local)
                .await
                .unwrap(),
            None,
        ),
        AdjacentCase::Daemon | AdjacentCase::RevokeAfterProbe => {
            let endpoints = host.listen().unwrap();
            let grant = host.grant_file_workspace(WS_P0).unwrap();
            let cache = tmp.path().join("adjacent-cache");
            std::fs::create_dir_all(&cache).unwrap();
            let library = TroveLibrary::connect_daemon(
                endpoints.platform.to_str().unwrap().into(),
                Some(endpoints.management.to_str().unwrap().into()),
                WS_P0.into(),
                Some(grant.clone()),
                cache.to_str().unwrap().into(),
                LibraryLocation::Local,
            )
            .await
            .unwrap();
            (library, Some(grant))
        }
    };
    let app = TroveUiApp::from_library(library.clone(), "adjacent".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    let pane_id = open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&targets[0])).await;
    let mut states = coord.media_stage_states_json(pane_id.clone()).unwrap();
    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::OpenSequence {
                sequence: MediaSequence::Flat { items: targets },
                group_index: 0,
                member_index: 0,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    for (index, bytes) in originals.iter().enumerate() {
        let generation = index as u64 + 1;
        let (_, current) = wait_json_stream(&mut states, |v: &serde_json::Value| {
            json_u64(&v["active_media_generation"]) == Some(generation)
        })
        .await;
        let image = TroveImageSession::open(
            coord
                .active_media_for_pane(pane_id.clone())
                .unwrap()
                .media(),
        )
        .unwrap();
        image.probe().await.unwrap();
        assert!(matches!(
            coord
                .media_stage_take_adjacent_image(pane_id.clone(), None, None, image.clone())
                .await,
            Err(MediaError::InvalidInput)
        ));
        let lease = image.reserve_input().unwrap().unwrap();
        if index == 1 && matches!(case, AdjacentCase::RevokeAfterProbe) {
            assert!(
                coord
                    .media_stage_adjacent_image_ready(pane_id.clone())
                    .unwrap()
            );
            assert!(host.revoke_file_grant(grant.as_ref().unwrap()));
            assert_eq!(
                coord
                    .media_stage_take_adjacent_image(pane_id.clone(), None, None, image.clone())
                    .await
                    .unwrap_err(),
                MediaError::Io,
            );
            assert!(
                !coord
                    .media_stage_adjacent_image_ready(pane_id.clone())
                    .unwrap()
            );
            drop(lease);
            image.close().await.unwrap();
            break;
        }
        let AdjacentImageInput {
            receipt,
            bytes: data,
        } = coord
            .media_stage_take_adjacent_image(pane_id.clone(), None, None, image.clone())
            .await
            .unwrap();
        assert_eq!(receipt.media_generation, generation);
        if index == 1 {
            assert_eq!(receipt.prefetched_bytes, bytes.len() as u64);
            assert_eq!(&data, bytes);
            assert!(matches!(
                coord
                    .media_stage_take_adjacent_image(pane_id.clone(), None, None, image.clone())
                    .await,
                Err(MediaError::InvalidInput)
            ));
        } else {
            assert_eq!(receipt.prefetched_bytes, 0);
            assert!(data.is_empty());
        }
        lease.finish().unwrap();
        drop(data);
        drop(lease);
        tokio::time::timeout(DEADLINE, async {
            while !coord
                .media_stage_adjacent_image_ready(pane_id.clone())
                .unwrap()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if index == 2 {
            // Close with the fourth original fully charged and still unconsumed.
            image.close().await.unwrap();
            break;
        }
        if index == 1 {
            coord
                .media_stage_discard_adjacent_image(pane_id.clone())
                .unwrap();
            assert!(
                !coord
                    .media_stage_adjacent_image_ready(pane_id.clone())
                    .unwrap()
            );
        }
        coord
            .dispatch_media_stage_json(
                pane_id.clone(),
                serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                    expected_open_id: current["open_id"].as_str().unwrap().to_owned(),
                })
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            coord
                .media_stage_take_adjacent_image(pane_id.clone(), None, None, image.clone())
                .await,
            Err(MediaError::Stale)
        ));
        image.close().await.unwrap();
        let pending: serde_json::Value = serde_json::from_str(
            &coord
                .media_stage_pending_work_json(pane_id.clone())
                .unwrap(),
        )
        .unwrap();
        let task: UiTaskRef = serde_json::from_value(
            pending
                .as_array()
                .unwrap()
                .iter()
                .find(|w| w["work"]["kind"] == "retire_native_media")
                .unwrap()
                .clone(),
        )
        .unwrap();
        let res_json = coord
            .complete_media_stage_work_two_phase_json(
                pane_id.clone(),
                task.clone(),
                serde_json::to_string(&MediaStageReply::NativeMediaRetired {
                    generation,
                    error: None,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        let decision: UiDispatchDecision = serde_json::from_str(&res_json).unwrap();
        assert_eq!(decision.admission, "applied");
        assert!(
            coord
                .acknowledge_media_stage_work(pane_id.clone(), task)
                .unwrap()
        );
    }
    drop(states);
    drive_coord_media_pane_close_with_acks(&coord, &pane_id).await;
    assert!(
        !coord
            .media_stage_adjacent_image_ready(pane_id.clone())
            .unwrap()
    );
    assert!(close_coordinator_with_acks(&coord).await.clean);
    assert!(app.close().await.clean);
    assert!(library.close().await.media_drained);
    host.close().await.unwrap();
}

#[tokio::test]
async fn adjacent_concurrent_close_drains_worker_for_all_callers() {
    let tmp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(host_config(tmp.path().join("adj-concurrent")))
        .await
        .unwrap();
    let direct = Library::local(host.files().owner().clone(), WS_P0);
    direct.catalog().initialize().await.unwrap();
    direct.view_store().initialize().await.unwrap();
    let mut targets = Vec::new();
    for (i, bytes) in [generate_real_png(24, 24), multi_block_png()]
        .iter()
        .enumerate()
    {
        let name = format!("adj-conc-{i}.png");
        let (id, file) = seed_file_item(
            &host,
            &direct,
            tmp.path(),
            &format!("adj-conc:{i}"),
            &name,
            bytes,
            "image/png",
        )
        .await;
        targets.push(MediaOpenTarget {
            session_id: "images".into(),
            query_generation: 1,
            row_id: id.clone(),
            title: name,
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: id,
            expected_hash: file.hash,
            expected_size: file.size,
            alias_occurrence: None,
            media_kind: MediaItemKind::Image,
        });
    }
    let library = TroveLibrary::from_host(host.clone(), WS_P0.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "adj-conc".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    let pane_id = open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&targets[0])).await;
    let mut states = coord.media_stage_states_json(pane_id.clone()).unwrap();
    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::OpenSequence {
                sequence: MediaSequence::Flat { items: targets },
                group_index: 0,
                member_index: 0,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    wait_json_stream(&mut states, |v: &serde_json::Value| {
        json_u64(&v["active_media_generation"]) == Some(1)
    })
    .await;
    let image = TroveImageSession::open(
        coord
            .active_media_for_pane(pane_id.clone())
            .unwrap()
            .media(),
    )
    .unwrap();
    image.probe().await.unwrap();
    let lease = image.reserve_input().unwrap().unwrap();
    let _ = coord
        .media_stage_take_adjacent_image(pane_id.clone(), None, None, image.clone())
        .await
        .unwrap();
    lease.finish().unwrap();
    drop(lease);
    tokio::time::timeout(DEADLINE, async {
        while !coord
            .media_stage_adjacent_image_ready(pane_id.clone())
            .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    image.close().await.unwrap();

    // Concurrent `close()` callers must share the winning drain and await the adjacent worker.
    let ack_coord = coord.clone();
    let ack_pane = pane_id.clone();
    let ack_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let mut closed = false;
        while !closed {
            tokio::select! {
                _ = tick.tick() => {
                    ack_coordinator_workspace_pending(&ack_coord).await;
                    ack_coordinator_thumbnails_drain(&ack_coord).await;
                    ack_coordinator_media_pending(&ack_coord, &ack_pane).await;
                }
                item = states.next() => {
                    match item {
                        Some(Ok(raw)) => {
                            let env: UiSnapshotEnvelope = serde_json::from_str(&raw).unwrap();
                            let snap: serde_json::Value = serde_json::from_str(&env.json).unwrap();
                            ack_coordinator_media_pending(&ack_coord, &ack_pane).await;
                            if snap["close_phase"]["phase"] == "closed" {
                                closed = true;
                            }
                        }
                        _ => break,
                    }
                }
            }
        }
    });
    let (r1, r2, r3) = tokio::join!(coord.close(), coord.close(), coord.close());
    ack_task.await.unwrap();
    assert!(r1.clean, "first close must be clean: {:?}", r1.errors);
    assert!(r2.clean, "second close must be clean: {:?}", r2.errors);
    assert!(r3.clean, "third close must be clean: {:?}", r3.errors);
    assert!(app.close().await.clean);
    assert!(library.close().await.media_drained);
    host.close().await.unwrap();
}

#[tokio::test]
async fn media_stage_playback_follows_set_playback_after_restore_seek_and_eof_rewind() {
    let tmp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(host_config(tmp.path().join("playback-order")))
        .await
        .unwrap();
    let direct = Library::local(host.files().owner().clone(), WS_P0);
    direct.catalog().initialize().await.unwrap();
    direct.view_store().initialize().await.unwrap();
    let mp4_bytes = generate_playable_multichunk_mp4(tmp.path(), "clip.mp4", 9);
    let (file_id, file) = seed_file_item(
        &host,
        &direct,
        tmp.path(),
        "playback-order:video",
        "clip.mp4",
        &mp4_bytes,
        "video/mp4",
    )
    .await;
    let target = MediaOpenTarget {
        session_id: "videos".into(),
        query_generation: 1,
        row_id: file_id.clone(),
        title: "clip.mp4".into(),
        work_id: None,
        artifact_id: None,
        binding_id: None,
        file_id,
        expected_hash: file.hash,
        expected_size: file.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::Video,
    };
    let library = TroveLibrary::from_host(host.clone(), WS_P0.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "playback-order".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    let pane_id = open_media_pane_in_coordinator(&coord, MediaPaneBinding::from(&target)).await;
    let mut states = coord.media_stage_states_json(pane_id.clone()).unwrap();

    // 1. Restore paused at 4000ms, then send early Playing intent BEFORE ObserveBackendReady.
    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::RestoreTarget {
                target,
                position_ms: 4_000,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    wait_json_stream(&mut states, |v: &serde_json::Value| {
        json_u64(&v["active_media_generation"]) == Some(1)
    })
    .await;

    let session = coord
        .active_media_for_pane(pane_id.clone())
        .unwrap()
        .media();
    let mut requests = session.attach_backend().unwrap();
    let open_req = tokio::time::timeout(DEADLINE, requests.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(open_req.target.intent, PlaybackIntent::Paused);

    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::SetPlaybackIntent {
                media_generation: 1,
                intent: trove_ui::PlaybackIntent::Playing,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    // Raw playback_intent is now Playing, yet the bridge MUST NOT issue Play before restore seek!
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        session.snapshot().desired.intent,
        PlaybackIntent::Paused,
        "bridge must not issue Play before restore seek completes"
    );

    // 2. ObserveBackendReady triggers SeekMedia(4000) -> SeekCompleted -> SetPlayback(true).
    //    `requests` is watch-backed, so Seek(4000) and Play may coalesce into one delivery,
    //    but generation must advance by +1 (Seek) and sequence by +2 (Seek then Play).
    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::ObserveBackendReady {
                media_generation: 1,
                duration_ms: Some(10_000),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let play_req = tokio::time::timeout(DEADLINE, async {
        loop {
            let req = requests.next().await.unwrap().unwrap();
            if req.target.intent == PlaybackIntent::Playing {
                break req;
            }
            assert_eq!(
                req.target.seek_us,
                Some(4_000_000),
                "intermediate request before Play must be the restore seek"
            );
        }
    })
    .await
    .expect("restore seek followed by Play");
    assert_eq!(play_req.target.seek_us, Some(4_000_000));
    assert_eq!(play_req.generation, open_req.generation + 1);
    assert_eq!(
        play_req.sequence,
        open_req.sequence + 2,
        "Seek(4000) and SetPlayback(true) must execute as two ordered commands"
    );

    // 3. ObserveEnded pauses; replaying from EOF must issue Seek(0) strictly before Play!
    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::ObserveEnded {
                media_generation: 1,
                backend_generation: play_req.generation,
                position_ms: 9_994,
                duration_ms: Some(10_000),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let pause_req = tokio::time::timeout(DEADLINE, async {
        loop {
            let req = requests.next().await.unwrap().unwrap();
            if req.target.intent == PlaybackIntent::Paused {
                break req;
            }
        }
    })
    .await
    .expect("ObserveEnded pauses playback");
    assert_eq!(pause_req.sequence, play_req.sequence + 1);

    coord
        .dispatch_media_stage_json(
            pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::SetPlaybackIntent {
                media_generation: 1,
                intent: trove_ui::PlaybackIntent::Playing,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let replay_req = tokio::time::timeout(DEADLINE, async {
        loop {
            let req = requests.next().await.unwrap().unwrap();
            if req.target.intent == PlaybackIntent::Playing {
                break req;
            }
            assert_eq!(
                req.target.seek_us,
                Some(0),
                "intermediate request before EOF replay must be rewind Seek(0)"
            );
        }
    })
    .await
    .expect("EOF rewind Seek(0) followed by Play");
    assert_eq!(replay_req.target.seek_us, Some(0));
    assert_eq!(replay_req.generation, pause_req.generation + 1);
    assert_eq!(
        replay_req.sequence,
        pause_req.sequence + 2,
        "EOF rewind Seek(0) and SetPlayback(true) must execute as two ordered commands"
    );

    let close_req = session.command(MediaCommand::Close).unwrap();
    session
        .report_backend(BackendReport {
            sequence: close_req.sequence,
            generation: close_req.generation,
            event: BackendEvent::Closed {
                result: MediaCloseResult {
                    first_error: None,
                    cleanup_errors: Vec::new(),
                    omitted_cleanup_errors: 0,
                },
            },
        })
        .unwrap();
    drop(requests);
    drop(session);
    drop(states);
    drive_coord_media_pane_close_with_acks(&coord, &pane_id).await;
    assert!(close_coordinator_with_acks(&coord).await.clean);
    assert!(app.close().await.clean);
    assert!(library.close().await.media_drained);
    host.close().await.unwrap();
}

#[tokio::test]
async fn automatic_view_route_reuses_live_mp4_reader_pane() {
    use serde_json::Value;
    use trove_ui::PaneReconcileSummary;

    struct Clip {
        work: String,
        file: String,
        manifest: Manifest,
        bytes: Vec<u8>,
    }

    let tmp = tempfile::tempdir().unwrap();
    let host = TroveHost::initialize(host_config(tmp.path().join("route")))
        .await
        .unwrap();
    let owner = host.files().owner();
    let direct = Library::local(owner.clone(), WS_P0);
    direct.catalog().initialize().await.unwrap();
    direct.view_store().initialize().await.unwrap();
    let dirs = direct
        .apply(
            "route:dir".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "videos".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Videos".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let seed = async |name: &str, index: u8| {
        let bytes = generate_playable_multichunk_mp4(tmp.path(), name, index);
        let manifest = import_blob(&host, tmp.path(), name, &bytes).await;
        let (work, file) = seed_work_in_dir(
            &direct,
            SeedWorkSpec {
                dir_id: &dirs.created_items["videos"],
                work_title: name,
                media_kind: "video",
                media_mime: "video/mp4",
                file_name: name,
                manifest: &manifest,
                import_ms: 1_700_000_000_000 + i64::from(index),
            },
        )
        .await;
        owner
            .item_mark_local_ready(direct.space(), file.clone())
            .await
            .unwrap();
        Clip {
            work,
            file,
            manifest,
            bytes,
        }
    };
    let first = seed("first.mp4", 1).await;
    let second = seed("second.mp4", 2).await;
    assert_ne!(first.manifest.hash, second.manifest.hash);
    warm_search_until_ready(&owner, direct.space(), None)
        .await
        .unwrap();

    let library = TroveLibrary::from_host(host.clone(), WS_P0.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "route".into(), None).unwrap();
    let coord = app.open_coordinator(None, None).await.unwrap();
    coord.reconcile_panes_json().await.unwrap();
    let workspace = || {
        serde_json::from_str::<WorkspaceSnapshot>(&coord.workspace_snapshot_json().unwrap())
            .unwrap()
    };
    let initial = workspace();
    let PaneNode::Leaf(source) = &initial.tabs[&initial.active_tab_id].root else {
        panic!("expected initial view")
    };
    let open = async |pane: &str, work: &str| {
        let mut views = coord.view_states_json(pane.to_owned()).unwrap();
        let dispatch = async |intent: ViewIntent| {
            coord
                .dispatch_view_json(pane.to_owned(), serde_json::to_string(&intent).unwrap())
                .await
                .unwrap();
        };
        dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await;
        let (_, view) =
            wait_json_stream(&mut views, |v: &ViewSnapshot| v.phase == ViewPhase::Ready).await;
        let row = view
            .rows
            .iter()
            .find(|r| r.work_id.as_deref() == Some(work))
            .unwrap();
        dispatch(ViewIntent::OpenMedia {
            row_id: row.row_id.clone(),
            member_index: None,
        })
        .await;
        let (_, resolved) = wait_json_stream(&mut views, |v: &ViewSnapshot| {
            v.resolved_media.is_some() || v.media_error.is_some()
        })
        .await;
        assert_eq!(resolved.media_error, None);
        let target = resolved.resolved_media.unwrap();
        assert_eq!(target.session_id, view.session_id);
        assert_eq!(target.query_generation, view.generation);
        assert_eq!(target.row_id, row.row_id);
        target
    };
    let mut tabs = coord.workspace_states_json();
    let first_source = open(&source.pane_id, &first.work).await;
    let (_, split) = wait_json_stream(&mut tabs, |w: &WorkspaceSnapshot| {
        w.active_tab_id != initial.active_tab_id
    })
    .await;
    let spawned: PaneReconcileSummary =
        serde_json::from_str(&coord.reconcile_panes_json().await.unwrap()).unwrap();
    let [pane] = spawned.spawned_media_panes.as_slice() else {
        panic!("expected one media pane")
    };
    let [view] = spawned.spawned_view_panes.as_slice() else {
        panic!("expected one split view")
    };
    let check = async |generation: u64, target: MediaOpenTarget, clip: &Clip| {
        let mut states = coord.media_stage_states_json(pane.to_owned()).unwrap();
        let (_, stage) = wait_json_stream(&mut states, |v: &Value| {
            json_u64(&v["active_media_generation"]) == Some(generation)
        })
        .await;
        assert_eq!(json_u64(&stage["media_generation"]), Some(generation));
        let active: MediaOpenTarget =
            serde_json::from_value(stage["current_target"].clone()).unwrap();
        assert_eq!(active, target);
        assert_eq!(active.work_id.as_ref(), Some(&clip.work));
        assert_eq!(active.file_id, clip.file);
        assert_eq!(active.expected_hash, clip.manifest.hash);
        assert_eq!(active.expected_size, clip.manifest.size);
        let media = coord.active_media_for_pane(pane.to_owned()).unwrap();
        assert_eq!(media.info().item_id, clip.file);
        assert_eq!(media.info().file.hash, clip.manifest.hash);
        assert!(
            read_full_media_bytes(&media, clip.manifest.size).await == clip.bytes,
            "generation {generation} returned different MP4 bytes"
        );
        media.media()
    };
    let previous = check(1, first_source, &first).await;

    // No player is attached. Only settle host-owned directives, leaving reader work to Rust.
    let ack = async |kind: &str, reply: MediaStageReply| {
        let mut states = coord.media_stage_states_json(pane.to_owned()).unwrap();
        let (_, stage) = wait_json_stream(&mut states, |v: &Value| {
            v["pending_work"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w["work"]["kind"] == kind)
        })
        .await;
        let task = stage["pending_work"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["work"]["kind"] == kind)
            .unwrap();
        coord
            .complete_media_stage_work_json(
                pane.to_owned(),
                serde_json::from_value(task.clone()).unwrap(),
                serde_json::to_string(&reply).unwrap(),
            )
            .await
            .unwrap();
    };
    let second_source = open(view, &second.work).await;
    ack("stop_audio", MediaStageReply::AudioStopped { error: None }).await;
    ack(
        "retire_native_media",
        MediaStageReply::NativeMediaRetired {
            generation: 1,
            error: None,
        },
    )
    .await;
    let current = check(2, second_source, &second).await;
    wait_session_closed(&previous).await;
    let after = workspace();
    assert_eq!(after.tabs.len(), initial.tabs.len() + 1);
    assert_eq!(after.active_tab_id, split.active_tab_id);
    let root = &after.tabs[&after.active_tab_id].root;
    assert_eq!(root.pane_count(), 2);
    let player = root.find_pane(pane).unwrap().as_media().unwrap();
    assert_eq!(player.binding.as_ref().unwrap().file_id, second.file);

    coord
        .dispatch_media_stage_json(
            pane.to_owned(),
            serde_json::to_string(&MediaStageIntent::Close).unwrap(),
        )
        .await
        .unwrap();
    ack("stop_audio", MediaStageReply::AudioStopped { error: None }).await;
    ack(
        "release_surfaces",
        MediaStageReply::SurfacesReleased { error: None },
    )
    .await;
    ack(
        "await_backend_close",
        MediaStageReply::BackendClosed {
            acknowledged: true,
            error: None,
        },
    )
    .await;
    wait_session_closed(&current).await;
    assert!(coord.active_media_for_pane(pane.to_owned()).is_none());
    assert!(coord.close().await.clean);
    assert!(app.close().await.clean);
    assert!(library.close().await.media_drained);
    host.close().await.unwrap();
}
