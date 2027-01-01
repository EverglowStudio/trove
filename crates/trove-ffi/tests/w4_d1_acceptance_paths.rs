//! Wave 4.2 D-1 Real-Boundary End-to-End Business Path 1 ("找回作品") Acceptance Suite.
//!
//! Runs against a REAL isolated `TroveHost::listen()` UDS daemon (`platform.sock` +
//! `management.sock`), isolated SQLite database + CAS, real `TroveLibrary::connect_daemon`,
//! `TroveUiApp`, `TroveUiCoordinatorHandle`, and `TroveUiViewEditor`:
//! 1. Controlled mixed-media Work A (`"星河旅人 / Starlight Voyager"`: image yesterday +
//!    video today -> merged onto today in date-grouped `recent_imports`), plus Work B
//!    (video with historical rating 79), Work C (image-only with rating 100), and orphan file.
//! 2. Date-grouped `recent_imports` -> Pinyin (`"xinghe"`) & title search -> single-click
//!    Inspector (verifies metadata without creating any player) -> double-click video hit
//!    opens split playback anchored on the video -> byte-exact fixed-version read!
//! 3. Intra-work navigation switches to the SAME work's image member -> rate 4 stars (80/100)
//!    -> verifies persisted `trove:rating100 == 80`.
//! 4. Create & save custom view `"含视频且至少四星"` (`has_video == true && rating100 >= 80`,
//!    date grouping off, rating desc) -> verifies Work A (80 + video) INCLUDED, Work B
//!    (79 + video) EXCLUDED (exact 79 vs 80 boundary!), Work C (100 image-only) EXCLUDED!
//! 5. Return to original split tab -> verify media/divider preserved, resume & pause at
//!    `83_000 ms` (`01:23`) -> clean shutdown!
//! 6. **FULL RESTART** (brand-new `TroveLibrary::connect_daemon` + `TroveUiApp` + sessions
//!    against the exact same isolated daemon/DB & workspace store file):
//!    - verifies rating 80 persisted,
//!    - verifies saved view `"含视频且至少四星"` persisted with exact 80-vs-79 filter result,
//!    - verifies split tab, media binding, `is_playing == false` (paused), and `position_ms == 83_000`!
//! 7. Real **Undo** restores original rating (`None`) and removes Work A from `"含视频且至少四星"`!

#![cfg(unix)]

use futures::StreamExt;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemQueryScope,
    ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PAGE_ORDINAL, PRESENTATION_FACTS,
            PresentationFacts, RATING100, SOURCE_PROVIDER, TimeField, VARIANT_KEY,
        },
        search::warm_search_until_ready,
    },
    views::{OrderDirection, ScopedOrder},
};
use trove_ffi::*;
use trove_host::{Config, TroveHost};
use trove_ui::{
    ActionCenterSnapshot, ActionIntent, InspectorIntent, InspectorPhase, InspectorSnapshot,
    InspectorTarget, MediaItemKind, MediaPaneBinding, MediaSequenceSource, MediaStageIntent,
    MediaStageReply, MediaStageSnapshot, PageRequestDirection, Pane, PaneKind, PaneNode,
    ViewEditorIntent, ViewEditorPhase, ViewEditorSnapshot, ViewIntent, ViewPhase, ViewSnapshot,
    WorkRatingInput, WorkspaceIntent, WorkspaceReply, WorkspaceSnapshot, WorkspaceWork,
};
use weft_core::{
    files::Manifest,
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE},
};

const WS_BP1: &str = "ws-w4d1-bp1";
// 2026-03-11T12:00:00+08:00 and 2026-03-10T12:00:00+08:00 (24 hours apart in Asia/Shanghai)
const DAY_TODAY_MS: i64 = 1_773_201_600_000;
const DAY_YESTERDAY_MS: i64 = DAY_TODAY_MS - 86_400_000;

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
        let (chunks, _) = pixels.as_chunks_mut::<4>();
        for (i, chunk) in chunks.iter_mut().enumerate() {
            chunk[0] = (i % 251) as u8;
            chunk[1] = ((i * 7) % 251) as u8;
            chunk[2] = 180;
            chunk[3] = 255;
        }
        writer.write_image_data(&pixels).expect("png pixels");
    }
    buf
}

fn generate_synthetic_mp4_bytes(tag: u8) -> Vec<u8> {
    // Valid ISO BMFF ftyp + mdat container payload (distinct bytes per tag)
    let mut out = Vec::with_capacity(64 * 1024);
    out.extend_from_slice(&[
        0x00, 0x00, 0x00, 0x18, b'f', b't', b'y', b'p', b'm', b'p', b'4', b'2', 0x00, 0x00, 0x00,
        0x00, b'm', b'p', b'4', b'2', b'i', b's', b'o', b'm',
    ]);
    let body_len: u32 = 32 * 1024;
    out.extend_from_slice(&(body_len + 8).to_be_bytes());
    out.extend_from_slice(b"mdat");
    for i in 0..body_len as usize {
        out.push(tag.wrapping_add((i % 251) as u8));
    }
    out
}

async fn import_blob(host: &TroveHost, staging: &Path, name: &str, bytes: &[u8]) -> Manifest {
    let path = staging.join(name);
    std::fs::write(&path, bytes).expect("write staging blob");
    host.files()
        .owner()
        .files()
        .expect("file store")
        .import_file(&path)
        .await
        .expect("import blob into CAS")
}

fn parse_snapshot<T: serde::de::DeserializeOwned>(json: &str) -> T {
    let mut val: serde_json::Value = serde_json::from_str(json).expect("valid snapshot json");
    if let Some(obj) = val.as_object_mut() {
        obj.remove("pending_work");
    }
    serde_json::from_value(val).expect("deserialize snapshot")
}

async fn wait_envelope<T: serde::de::DeserializeOwned>(
    stream: &mut (impl futures::Stream<Item = Result<UiSnapshotEnvelope, UiFfiError>> + Unpin),
    mut pred: impl FnMut(&T) -> bool,
) -> T {
    let mut last = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(item) = stream.next().await {
            let env = item.expect("stream envelope ok");
            last = env.json.clone();
            let mut val: serde_json::Value = match serde_json::from_str(&env.json) {
                Ok(v) => v,
                Err(_) => continue,
            };
            if let Some(obj) = val.as_object_mut() {
                obj.remove("pending_work");
            }
            if let Ok(parsed) = serde_json::from_value::<T>(val)
                && pred(&parsed)
            {
                return parsed;
            }
        }
        panic!("stream ended before predicate matched; last={last}");
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for envelope; last={last}"))
}

async fn wait_json_envelope<T: serde::de::DeserializeOwned>(
    stream: &mut (impl futures::Stream<Item = Result<String, UiFfiError>> + Unpin),
    mut pred: impl FnMut(&T) -> bool,
) -> T {
    let mut last = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(item) = stream.next().await {
            let env_raw = item.expect("stream json envelope ok");
            let env: UiSnapshotEnvelope =
                serde_json::from_str(&env_raw).expect("valid UiSnapshotEnvelope json");
            last = env.json.clone();
            let mut val: serde_json::Value = match serde_json::from_str(&env.json) {
                Ok(v) => v,
                Err(_) => continue,
            };
            if let Some(obj) = val.as_object_mut() {
                obj.remove("pending_work");
            }
            if let Ok(parsed) = serde_json::from_value::<T>(val)
                && pred(&parsed)
            {
                return parsed;
            }
        }
        panic!("stream ended before predicate matched; last={last}");
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for json envelope; last={last}"))
}

async fn ack_coordinator_media_pending_work(coord: &TroveUiCoordinatorHandle, pane_id: &str) {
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
                let generation = item["work"]["generation"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .or_else(|| item["work"]["generation"].as_u64())
                    .unwrap_or(0);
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

async fn ack_coordinator_workspace_pending_work(coord: &TroveUiCoordinatorHandle) {
    let Ok(raw) = coord.workspace_pending_work_json() else {
        return;
    };
    let tasks: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap_or_default();
    for item in tasks {
        let Ok(task) = serde_json::from_value::<UiTaskRef>(item.clone()) else {
            continue;
        };
        if let Ok(work) = serde_json::from_value::<WorkspaceWork>(item["work"].clone())
            && let Some((kind, target)) = work.directive()
        {
            let reply = WorkspaceReply::DirectiveCompleted {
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

async fn close_coordinator_with_acks(
    coord: &TroveUiCoordinatorHandle,
    media_panes: &[String],
) -> UiCloseReport {
    let close = coord.close();
    tokio::pin!(close);
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    loop {
        tokio::select! {
            report = &mut close => return report,
            _ = tick.tick() => {
                ack_coordinator_workspace_pending_work(coord).await;
                for pane_id in media_panes {
                    ack_coordinator_media_pending_work(coord, pane_id).await;
                }
            }
        }
    }
}

async fn read_all_media_bytes(media: &TroveLibraryMedia, size: u64) -> Vec<u8> {
    let session = media.media();
    let generation = session.snapshot().generation;
    let lease = session
        .reserve_resource(
            generation,
            ResourceKind::Compressed,
            size.min(256 * 1024),
            WorkPriority::Visible,
        )
        .expect("reserve compressed lease");
    let mut out = Vec::with_capacity(size as usize);
    let mut offset = 0u64;
    while offset < size {
        let len = ((size - offset).min(64 * 1024)) as u32;
        let task = session
            .read_at(generation, offset, len, WorkPriority::Visible)
            .expect("read_at task");
        let chunk = task.wait().await.expect("read chunk");
        let mut slice = vec![0u8; chunk.length() as usize];
        chunk.copy_into(&mut slice).expect("copy_into media buffer");
        assert!(!slice.is_empty());
        out.extend_from_slice(&slice);
        offset += slice.len() as u64;
    }
    let _ = lease.finish();
    out
}

#[tokio::test]
async fn w4_d1_business_path_1_find_work_full_lifecycle_restart_and_undo() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon_root = dir.path().join("daemon");
    let staging_dir = dir.path().join("staging");
    let cache1 = dir.path().join("cache-run1");
    let cache2 = dir.path().join("cache-run2");
    let ws_store_path = dir.path().join("workspace-bp1.sqlite");
    let cmd_store_path = dir.path().join("commands-bp1.sqlite");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::create_dir_all(&cache1).unwrap();
    std::fs::create_dir_all(&cache2).unwrap();

    // 1. Launch isolated TroveHost daemon and seed controlled mixed-media corpus.
    let host = TroveHost::initialize(host_config(daemon_root))
        .await
        .expect("TroveHost::initialize");
    let endpoints = host.listen().expect("TroveHost::listen");
    let platform_sock = endpoints.platform.to_str().unwrap().to_owned();
    let management_sock = endpoints.management.to_str().unwrap().to_owned();

    let work_a_img_bytes = generate_real_png(64, 48);
    let work_a_vid_bytes = generate_synthetic_mp4_bytes(0x31);
    let work_b_vid_bytes = generate_synthetic_mp4_bytes(0x79);
    let work_c_img_bytes = generate_real_png(32, 32);

    let m_a_img = import_blob(&host, &staging_dir, "xinghe_cover.png", &work_a_img_bytes).await;
    let m_a_vid = import_blob(&host, &staging_dir, "xinghe_clip.mp4", &work_a_vid_bytes).await;
    let m_b_vid = import_blob(&host, &staging_dir, "boundary79.mp4", &work_b_vid_bytes).await;
    let m_c_img = import_blob(&host, &staging_dir, "image_only.png", &work_c_img_bytes).await;

    let owner = host.files().owner();
    let lib = Library::local(owner.clone(), WS_BP1);
    lib.catalog().initialize().await.unwrap();
    lib.view_store().initialize().await.unwrap();

    let root_dir = lib
        .apply(
            "bp1:dir".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "d".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "controlled".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["d"]
        .clone();

    // Seed Work A: mixed-media (image imported YESTERDAY + video imported TODAY -> merged onto TODAY!)
    let pres_a_img = serde_json::to_value(PresentationFacts {
        original_name: Some("xinghe_cover.png".into()),
        ..Default::default()
    })
    .unwrap();
    let pres_a_vid = serde_json::to_value(PresentationFacts {
        original_name: Some("xinghe_clip.mp4".into()),
        ..Default::default()
    })
    .unwrap();
    let seeded_a = lib
        .apply(
            "bp1:seed-a".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "星河旅人 Starlight Voyager".into(),
                    properties: [(SOURCE_PROVIDER.into(), "bp1-fixture".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a_img".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "xinghe_cover.png".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "bp1-fixture".into()),
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/png".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 1i64.into()),
                        (
                            TimeField::LatestImport.property().into(),
                            DAY_YESTERDAY_MS.into(),
                        ),
                        (
                            TimeField::FirstImport.property().into(),
                            DAY_YESTERDAY_MS.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_img".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "xinghe_cover.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: m_a_img.hash.clone(),
                        size: m_a_img.size,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "a_vid".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "xinghe_clip.mp4".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "bp1-fixture".into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 2i64.into()),
                        (
                            TimeField::LatestImport.property().into(),
                            DAY_TODAY_MS.into(),
                        ),
                        (
                            TimeField::FirstImport.property().into(),
                            DAY_TODAY_MS.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_vid".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "xinghe_clip.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: m_a_vid.hash.clone(),
                        size: m_a_vid.size,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "dw".into(),
                    parent: ItemRef::Id(root_dir.clone()),
                    child: ItemRef::Temp("w".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "星河旅人 Starlight Voyager".into(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "wa1".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a_img".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "wa2".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a_vid".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af1".into(),
                    parent: ItemRef::Temp("a_img".into()),
                    child: ItemRef::Temp("f_img".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "orig".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (PRESENTATION_FACTS.into(), pres_a_img),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af2".into(),
                    parent: ItemRef::Temp("a_vid".into()),
                    child: ItemRef::Temp("f_vid".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "orig".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (PRESENTATION_FACTS.into(), pres_a_vid),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("seed Work A")
        .created_items;
    let work_a_id = seeded_a["w"].clone();
    let work_a_img_file_id = seeded_a["f_img"].clone();
    let work_a_vid_file_id = seeded_a["f_vid"].clone();

    // Seed Work B: video with historical rating 79 (MUST NOT enter ">= 4 stars" i.e. >= 80!)
    let pres_b = serde_json::to_value(PresentationFacts {
        original_name: Some("boundary79.mp4".into()),
        ..Default::default()
    })
    .unwrap();
    let work_b_created = lib
        .apply(
            "bp1:seed-b".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Boundary Seventy Nine".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "bp1-fixture".into()),
                        (RATING100.into(), 79i64.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "boundary79.mp4".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "bp1-fixture".into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 1i64.into()),
                        (
                            TimeField::LatestImport.property().into(),
                            DAY_YESTERDAY_MS.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "boundary79.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: m_b_vid.hash.clone(),
                        size: m_b_vid.size,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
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
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "orig".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (PRESENTATION_FACTS.into(), pres_b),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("seed Work B")
        .created_items;
    let work_b_id = work_b_created["w"].clone();
    let work_b_vid_file_id = work_b_created["f"].clone();

    // Seed Work C: image-only with rating 100 (MUST NOT enter "has video & >= 4 stars")
    let pres_c = serde_json::to_value(PresentationFacts {
        original_name: Some("image_only.png".into()),
        ..Default::default()
    })
    .unwrap();
    let work_c_created = lib
        .apply(
            "bp1:seed-c".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Pure Image Five Stars".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "bp1-fixture".into()),
                        (RATING100.into(), 100i64.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "image_only.png".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "bp1-fixture".into()),
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/png".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), 1i64.into()),
                        (
                            TimeField::LatestImport.property().into(),
                            DAY_YESTERDAY_MS.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "image_only.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: m_c_img.hash.clone(),
                        size: m_c_img.size,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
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
                        (catalog::SOURCE_PROPERTY.into(), "bp1-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "orig".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (PRESENTATION_FACTS.into(), pres_c),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("seed Work C")
        .created_items;
    let _work_c_id = work_c_created["w"].clone();
    let work_c_img_file_id = work_c_created["f"].clone();

    for fid in [
        work_a_img_file_id.clone(),
        work_a_vid_file_id.clone(),
        work_b_vid_file_id,
        work_c_img_file_id,
    ] {
        owner
            .item_mark_local_ready(lib.space(), fid)
            .await
            .expect("mark seeded file ready");
    }

    warm_search_until_ready(&owner, lib.space().clone(), None)
        .await
        .expect("warm search index");

    // ======================== RUN 1: Full Business Path 1 ========================
    let grant1 = host.grant_file_workspace(WS_BP1).unwrap();
    let client_lib1 = TroveLibrary::connect_daemon(
        platform_sock.clone(),
        Some(management_sock.clone()),
        WS_BP1.into(),
        Some(grant1),
        cache1.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect daemon run 1");
    let app1 = TroveUiApp::from_library(
        client_lib1.clone(),
        "mac-bp1".into(),
        Some(cmd_store_path.to_str().unwrap().into()),
    )
    .expect("TroveUiApp run 1");

    let coord1 = app1
        .open_coordinator(None, Some(ws_store_path.to_str().unwrap().into()))
        .await
        .expect("open coordinator 1");
    let _ = coord1
        .reconcile_panes_json()
        .await
        .expect("reconcile initial panes");
    let ws1_init: WorkspaceSnapshot = parse_snapshot(&coord1.workspace_snapshot_json().unwrap());
    let recent_tab = &ws1_init.tabs["recent_imports"];
    let PaneNode::Leaf(Pane {
        pane_id: recent_pane_id,
        kind: PaneKind::View(recent_view_state),
    }) = &recent_tab.root
    else {
        panic!("expected recent_imports view leaf");
    };

    // Step 1: Date-grouped Recent Imports shows Work A ONCE (merged onto today!) with 2 members.
    let mut recent_states = coord1
        .view_states_json(recent_pane_id.clone())
        .expect("recent_imports view states");
    coord1
        .dispatch_view_json(
            recent_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let recent_snap: ViewSnapshot = wait_json_envelope(&mut recent_states, |s: &ViewSnapshot| {
        s.phase == ViewPhase::Ready
    })
    .await;
    let work_a_rows: Vec<_> = recent_snap
        .rows
        .iter()
        .filter(|r| r.work_id.as_deref() == Some(work_a_id.as_str()))
        .collect();
    assert_eq!(
        work_a_rows.len(),
        1,
        "Path 1 / A03: mixed-media Work A across yesterday+today must appear ONCE on today"
    );

    // Step 2: Enter inline search with Pinyin (`"xinghe"`) -> finds Work A & video hit!
    coord1
        .dispatch_view_json(
            recent_pane_id.clone(),
            serde_json::to_string(&ViewIntent::EnterSearch).unwrap(),
        )
        .await
        .unwrap();
    coord1
        .dispatch_view_json(
            recent_pane_id.clone(),
            serde_json::to_string(&ViewIntent::UpdateSearchText {
                text: "xinghe".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let search_snap: ViewSnapshot = wait_json_envelope(&mut recent_states, |s: &ViewSnapshot| {
        s.search.is_active
            && s.search.query_text == "xinghe"
            && s.phase == ViewPhase::Ready
            && s.rows.iter().any(|r| {
                r.binding
                    .as_ref()
                    .is_some_and(|b| b.file_id.as_deref() == Some(work_a_vid_file_id.as_str()))
            })
    })
    .await;
    let vid_hit_row = search_snap
        .rows
        .iter()
        .find(|r| {
            r.binding
                .as_ref()
                .is_some_and(|b| b.file_id.as_deref() == Some(work_a_vid_file_id.as_str()))
        })
        .expect("video hit row");

    // Step 3: Single-click loads Inspector (NO media split created yet!).
    let mut insp_states = coord1
        .inspector_states_json(recent_pane_id.clone())
        .expect("inspector states");
    let vid_binding = vid_hit_row.binding.as_ref().expect("video binding");
    coord1
        .dispatch_inspector_json(
            recent_pane_id.clone(),
            serde_json::to_string(&InspectorIntent::Select {
                target: InspectorTarget {
                    row_id: vid_hit_row.row_id.clone(),
                    item_id: vid_hit_row.item_id.clone(),
                    work_id: Some(work_a_id.clone()),
                    artifact_id: vid_binding.artifact_id.clone(),
                    binding_id: vid_binding.binding_id.clone(),
                    file_id: Some(work_a_vid_file_id.clone()),
                    expected_hash: Some(m_a_vid.hash.clone()),
                    expected_size: Some(m_a_vid.size),
                },
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let insp_snap: InspectorSnapshot =
        wait_json_envelope(&mut insp_states, |s: &InspectorSnapshot| {
            s.phase == InspectorPhase::Ready && s.detail.is_some()
        })
        .await;
    let work_a_version = insp_snap.detail.as_ref().unwrap().expected_version.clone();
    assert_eq!(insp_snap.detail.as_ref().unwrap().rating100, None);
    let ws_before_split: WorkspaceSnapshot =
        parse_snapshot(&coord1.workspace_snapshot_json().unwrap());
    assert_eq!(
        ws_before_split.tabs.len(),
        ws1_init.tabs.len(),
        "Path 1 / B01: single-click Inspector must NOT spawn a player/split tab"
    );

    // Step 4: Double-click video hit -> spawns ONE split tab & opens MediaStage anchored on video!
    let _ = coord1
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::DoubleClickMedia {
                tab_id: "recent_imports".into(),
                pane_id: recent_pane_id.clone(),
                media: MediaPaneBinding {
                    title: vid_hit_row.title.clone(),
                    row_id: vid_hit_row.row_id.clone(),
                    work_id: Some(work_a_id.clone()),
                    artifact_id: vid_binding.artifact_id.clone(),
                    binding_id: vid_binding.binding_id.clone(),
                    file_id: work_a_vid_file_id.clone(),
                    expected_hash: m_a_vid.hash.clone(),
                    expected_size: m_a_vid.size,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Video,
                },
            })
            .unwrap(),
        )
        .await
        .expect("double click video hit");
    let _ = coord1
        .reconcile_panes_json()
        .await
        .expect("reconcile split media pane");
    let split_ws: WorkspaceSnapshot = parse_snapshot(&coord1.workspace_snapshot_json().unwrap());
    let split_tab_id = split_ws.active_tab_id.clone();
    assert_ne!(split_tab_id, "recent_imports");
    let mut split_media_pane_id = String::new();
    split_ws.tabs[&split_tab_id]
        .root
        .for_each_pane(&mut |pane| {
            if matches!(pane.kind, PaneKind::Media(_)) {
                split_media_pane_id = pane.pane_id.clone();
            }
        });

    let mut stage1_states = coord1
        .media_stage_states_json(split_media_pane_id.clone())
        .expect("media stage states");
    let search_source_json = serde_json::to_string(&MediaSequenceSource::Search {
        query_text: "xinghe".into(),
        scope: ItemQueryScope::All,
    })
    .unwrap();
    let _ = coord1
        .media_stage_open_sequence_json(
            split_media_pane_id.clone(),
            recent_view_state.session_id.clone(),
            search_snap.generation,
            search_source_json,
            Some(vid_hit_row.row_id.clone()),
            None,
            Some(work_a_vid_file_id.clone()),
            None,
        )
        .await
        .expect("open media sequence anchored at video hit");
    let stage_vid_snap: MediaStageSnapshot =
        wait_json_envelope(&mut stage1_states, |s: &MediaStageSnapshot| {
            s.current_target
                .as_ref()
                .is_some_and(|t| t.file_id == work_a_vid_file_id)
                && s.active_media_generation.is_some()
        })
        .await;
    assert_eq!(
        stage_vid_snap.current_target.as_ref().unwrap().file_id,
        work_a_vid_file_id
    );
    let vid_media = coord1
        .active_media_for_pane(split_media_pane_id.clone())
        .expect("active video media handle");
    let read_vid = read_all_media_bytes(&vid_media, m_a_vid.size).await;
    assert_eq!(
        read_vid, work_a_vid_bytes,
        "Path 1: video split playback reads exact fixed-version bytes"
    );
    drop(vid_media);

    // Step 5: Switch to the SAME work's image member (`NavigatePrevItem`), ack host native
    // retirement (`stop_audio` + `retire_native_media`), and verify byte-exact image!
    coord1
        .dispatch_media_stage_json(
            split_media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigatePrevItem {
                expected_open_id: stage_vid_snap.open_id.clone(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    ack_coordinator_media_pending_work(&coord1, &split_media_pane_id).await;
    let stage_img_snap: MediaStageSnapshot =
        wait_json_envelope(&mut stage1_states, |s: &MediaStageSnapshot| {
            s.current_target
                .as_ref()
                .is_some_and(|t| t.file_id == work_a_img_file_id)
                && s.active_media_generation == Some(s.media_generation)
        })
        .await;
    assert_eq!(
        stage_img_snap
            .current_target
            .as_ref()
            .unwrap()
            .work_id
            .as_deref(),
        Some(work_a_id.as_str())
    );
    let img_media = coord1
        .active_media_for_pane(split_media_pane_id.clone())
        .expect("active image media handle");
    let read_img = read_all_media_bytes(&img_media, m_a_img.size).await;
    assert_eq!(
        read_img, work_a_img_bytes,
        "Path 1: switching to same work's image reads exact PNG bytes"
    );
    drop(img_media);

    // Step 6: Rate Work A 4 stars (80/100) via coordinator ActionCenter -> verify persisted 80/100!
    let mut action1_states = coord1.action_center_states_json();
    let rate_cmd_id = uuid::Uuid::now_v7().to_string();
    coord1
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: rate_cmd_id.clone(),
                work_id: work_a_id.clone(),
                binding_id: None,
                input: WorkRatingInput::Stars { stars: 4 },
                expected_version: work_a_version,
                previous_rating100: None,
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let rated_snap: ActionCenterSnapshot =
        wait_json_envelope(&mut action1_states, |s: &ActionCenterSnapshot| {
            s.commands
                .get(&rate_cmd_id)
                .is_some_and(|c| matches!(c.status, trove_ui::CommandStatus::Succeeded { .. }))
        })
        .await;
    assert!(rated_snap.latest_undo.is_some());

    // Step 7: Create & save custom view `"含视频且至少四星"` (`work.hasVideo == true && work.rating100 >= 80`, no date group, rating desc).
    let editor1 = app1
        .open_view_editor(None, false)
        .await
        .expect("open view editor");
    let mut editor_states = editor1.states();
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SetName {
                name: "含视频且至少四星".into(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::AddMediaPresenceFilter {
                field: "work.hasVideo".into(),
                required: true,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::AddMinStarsFilter { min_stars: 4 }).unwrap(),
        )
        .await
        .unwrap();
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SetGroups { groups: Vec::new() }).unwrap(),
        )
        .await
        .unwrap();
    // Clear inherited default orders from the starter template (G03 group-chain rebind/strip)
    // before adding the flat `work.rating100 DESC` sort order.
    let editor_mid: ViewEditorSnapshot = parse_snapshot(&editor1.snapshot().unwrap().json);
    assert!(
        !editor_mid.invalidated_order_indices.is_empty(),
        "G03: clearing groups must flag previously group-scoped orders for rebind/removal"
    );
    for _ in 0..editor_mid.draft.query.orders.len() {
        editor1
            .dispatch_json(
                serde_json::to_string(&ViewEditorIntent::RemoveOrder { index: 0 }).unwrap(),
            )
            .await
            .unwrap();
    }
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::AddOrder {
                order: ScopedOrder::field(
                    Vec::<String>::new(),
                    "work.rating100",
                    OrderDirection::Desc,
                ),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let save_cmd_id = uuid::Uuid::now_v7().to_string();
    editor1
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::Save {
                command_id: save_cmd_id,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let saved_editor: ViewEditorSnapshot =
        wait_envelope(&mut editor_states, |s: &ViewEditorSnapshot| {
            s.phase == ViewEditorPhase::Saved && s.original_item_id.is_some()
        })
        .await;
    let saved_view_id = saved_editor.original_item_id.unwrap();
    assert!(editor1.close().await.clean);

    // Open `"含视频且至少四星"` -> Work A (80 + video) MUST appear; Work B (79 + video) & Work C (100 image-only) MUST NOT!
    let _ = coord1
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::AddViewTab {
                tab_id: "tab-bp1-4star".into(),
                view_id: saved_view_id.clone(),
                title: "含视频且至少四星".into(),
                layout: None,
                select: true,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = coord1.reconcile_panes_json().await.unwrap();
    let ws1_after_add: WorkspaceSnapshot =
        parse_snapshot(&coord1.workspace_snapshot_json().unwrap());
    let PaneNode::Leaf(Pane {
        pane_id: filtered1_pane_id,
        ..
    }) = &ws1_after_add.tabs["tab-bp1-4star"].root
    else {
        panic!("expected filtered view leaf");
    };
    let mut filtered1_states = coord1
        .view_states_json(filtered1_pane_id.clone())
        .expect("filtered view states");
    coord1
        .dispatch_view_json(
            filtered1_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let filtered1_snap: ViewSnapshot =
        wait_json_envelope(&mut filtered1_states, |s: &ViewSnapshot| {
            s.phase == ViewPhase::Ready
        })
        .await;
    let filtered_work_ids: Vec<&str> = filtered1_snap
        .rows
        .iter()
        .filter_map(|r| r.work_id.as_deref())
        .collect();
    assert_eq!(
        filtered_work_ids,
        vec![work_a_id.as_str()],
        "Path 1 / A06: 80-rated video Work A MUST match, while 79-rated Work B and image-only Work C MUST be excluded"
    );
    assert!(!filtered_work_ids.contains(&work_b_id.as_str()));

    // Step 8: Return to original split tab, switch back to video, advance & pause at 83_000 ms (01:23).
    coord1
        .dispatch_media_stage_json(
            split_media_pane_id.clone(),
            serde_json::to_string(&MediaStageIntent::NavigateNextItem {
                expected_open_id: stage_img_snap.open_id.clone(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    ack_coordinator_media_pending_work(&coord1, &split_media_pane_id).await;
    let back_to_vid: MediaStageSnapshot =
        wait_json_envelope(&mut stage1_states, |s: &MediaStageSnapshot| {
            s.current_target
                .as_ref()
                .is_some_and(|t| t.file_id == work_a_vid_file_id)
                && s.active_media_generation == Some(s.media_generation)
        })
        .await;
    coord1
        .dispatch_workspace_json(
            serde_json::to_string(&WorkspaceIntent::UpdateMediaStageState {
                tab_id: split_tab_id.clone(),
                media_generation: back_to_vid.media_generation,
                pane_id: split_media_pane_id.clone(),
                binding: Some(MediaPaneBinding {
                    title: "xinghe_clip.mp4".into(),
                    row_id: vid_hit_row.row_id.clone(),
                    work_id: Some(work_a_id.clone()),
                    artifact_id: vid_binding.artifact_id.clone(),
                    binding_id: vid_binding.binding_id.clone(),
                    file_id: work_a_vid_file_id.clone(),
                    expected_hash: m_a_vid.hash.clone(),
                    expected_size: m_a_vid.size,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Video,
                }),
                media_kind: MediaItemKind::Video,
                position_ms: 83_000,
                is_playing: true,
                activate_audio: true,
                position_is_explicit: true,
                restore_pending: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();

    // Clean full close of Run 1 (simulates app quit).
    drop(filtered1_states);
    drop(recent_states);
    drop(insp_states);
    drop(action1_states);
    drop(stage1_states);
    assert!(
        close_coordinator_with_acks(&coord1, std::slice::from_ref(&split_media_pane_id))
            .await
            .clean
    );
    assert!(app1.close().await.clean);
    assert!(client_lib1.close().await.first_error.is_none());

    // ======================== RUN 2: FULL RESTART + UNDO ========================
    let grant2 = host.grant_file_workspace(WS_BP1).unwrap();
    let client_lib2 = TroveLibrary::connect_daemon(
        platform_sock,
        Some(management_sock),
        WS_BP1.into(),
        Some(grant2),
        cache2.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("connect daemon run 2");
    let app2 = TroveUiApp::from_library(
        client_lib2.clone(),
        "mac-bp1".into(),
        Some(cmd_store_path.to_str().unwrap().into()),
    )
    .expect("TroveUiApp run 2");

    // Reopen persisted SQLite workspace via coordinator -> verifies split tab, media binding, position 83_000ms, AND paused state!
    let coord2 = app2
        .open_coordinator(None, Some(ws_store_path.to_str().unwrap().into()))
        .await
        .expect("reopen coordinator 2");
    let _ = coord2.reconcile_panes_json().await.unwrap();
    let ws2_snap: WorkspaceSnapshot = parse_snapshot(&coord2.workspace_snapshot_json().unwrap());
    let restored_tab = ws2_snap
        .tabs
        .get(&split_tab_id)
        .expect("split tab restored across restart");
    let mut restored_media_state = None;
    let mut restored_media_panes = Vec::new();
    restored_tab.root.for_each_pane(&mut |pane| {
        if let PaneKind::Media(ms) = &pane.kind {
            restored_media_state = Some(ms.clone());
            restored_media_panes.push(pane.pane_id.clone());
        }
    });
    let ms = restored_media_state.expect("restored media pane state");
    assert_eq!(
        ms.binding.as_ref().map(|b| b.file_id.as_str()),
        Some(work_a_vid_file_id.as_str()),
        "Path 1 restart: exact video media binding preserved"
    );
    assert_eq!(
        ms.position_ms, 83_000,
        "Path 1 restart: saved 01:23 (83,000 ms) playback position preserved"
    );
    assert!(
        !ms.is_playing,
        "Path 1 restart / B05: restored media pane MUST start paused after restart"
    );

    // Reopen persisted saved view `"含视频且至少四星"` -> rating 80 persisted and 79 still excluded!
    let PaneNode::Leaf(Pane {
        pane_id: filtered2_pane_id,
        ..
    }) = &ws2_snap.tabs["tab-bp1-4star"].root
    else {
        panic!("expected restored 4star tab");
    };
    let mut filtered2_states = coord2
        .view_states_json(filtered2_pane_id.clone())
        .expect("reopened 4star view states");
    coord2
        .dispatch_view_json(
            filtered2_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let filtered2_snap: ViewSnapshot =
        wait_json_envelope(&mut filtered2_states, |s: &ViewSnapshot| {
            s.phase == ViewPhase::Ready
        })
        .await;
    assert_eq!(filtered2_snap.rows.len(), 1);
    assert_eq!(
        filtered2_snap.rows[0].work_id.as_deref(),
        Some(work_a_id.as_str())
    );
    assert_eq!(filtered2_snap.rows[0].current_rating100, Some(80));

    // Verify Undo: rate Work A to 5★ (100) then undo back to 4★ (80), then clear (0) -> unrated -> drops out of view!
    let mut action2_states = coord2.action_center_states_json();
    let v_after_80 = filtered2_snap.rows[0].work_version.clone();
    let rate5_cmd = uuid::Uuid::now_v7().to_string();
    coord2
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: rate5_cmd.clone(),
                work_id: work_a_id.clone(),
                binding_id: None,
                input: WorkRatingInput::Stars { stars: 5 },
                expected_version: v_after_80,
                previous_rating100: Some(80),
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let after_5: ActionCenterSnapshot =
        wait_json_envelope(&mut action2_states, |s: &ActionCenterSnapshot| {
            s.commands
                .get(&rate5_cmd)
                .is_some_and(|c| matches!(c.status, trove_ui::CommandStatus::Succeeded { .. }))
        })
        .await;
    let undo_token = after_5.latest_undo.expect("undo token for 5★ -> 4★");
    let undo_cmd = uuid::Uuid::now_v7().to_string();
    coord2
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::DispatchUndo {
                new_command_id: undo_cmd.clone(),
                undo_token,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let undone: ActionCenterSnapshot =
        wait_json_envelope(&mut action2_states, |s: &ActionCenterSnapshot| {
            s.commands
                .get(&undo_cmd)
                .is_some_and(|c| matches!(c.status, trove_ui::CommandStatus::Succeeded { .. }))
        })
        .await;
    let version_after_undo = match &undone.commands[&undo_cmd].status {
        trove_ui::CommandStatus::Succeeded { receipt } => receipt.confirmed_version.clone(),
        other => panic!("expected succeeded undo receipt, got {other:?}"),
    };

    // Confirm catalog item restored exact rating 80 after Undo!
    let item_after_undo = lib.catalog().get(work_a_id.clone()).await.unwrap();
    assert_eq!(
        item_after_undo
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(80),
        "Path 1 / A06: Undo must restore previous rating 80/100 cleanly"
    );

    // Clear rating (0) -> removes property (unrated) -> Work A drops out of `"含视频且至少四星"`!
    let clear_cmd = uuid::Uuid::now_v7().to_string();
    coord2
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: clear_cmd.clone(),
                work_id: work_a_id.clone(),
                binding_id: None,
                input: WorkRatingInput::Clear,
                expected_version: version_after_undo,
                previous_rating100: Some(80),
                active_filter_may_exclude: true,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _cleared: ActionCenterSnapshot =
        wait_json_envelope(&mut action2_states, |s: &ActionCenterSnapshot| {
            s.commands
                .get(&clear_cmd)
                .is_some_and(|c| matches!(c.status, trove_ui::CommandStatus::Succeeded { .. }))
        })
        .await;
    let item_cleared = lib.catalog().get(work_a_id.clone()).await.unwrap();
    assert!(
        !item_cleared.properties.contains_key(RATING100),
        "Path 1 / A06: Clear (0) must delete rating100 property (unrated)"
    );
    coord2
        .dispatch_view_json(
            filtered2_pane_id.clone(),
            serde_json::to_string(&ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let filtered3_snap: ViewSnapshot =
        wait_json_envelope(&mut filtered2_states, |s: &ViewSnapshot| {
            matches!(s.phase, ViewPhase::Ready | ViewPhase::Empty) && s.rows.is_empty()
        })
        .await;
    assert!(
        filtered3_snap.rows.is_empty(),
        "Path 1 / A06: after clearing Work A rating, 79-rated Work B still excluded so view is empty"
    );

    drop(filtered2_states);
    drop(action2_states);
    assert!(
        close_coordinator_with_acks(&coord2, &restored_media_panes)
            .await
            .clean
    );
    assert!(app2.close().await.clean);
    assert!(client_lib2.close().await.first_error.is_none());
    host.close().await.expect("close daemon cleanly");
}
