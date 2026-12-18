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

use futures::StreamExt;
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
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
    ActionCenterSnapshot, ActionIntent, CommandStatus, ComputedLayout, ConnectionIntent,
    ConnectionPhase, ConnectionSnapshot, InspectorIntent, InspectorPhase, InspectorSnapshot,
    InspectorTarget, MediaItemKind, MediaOpenTarget, MediaSequence, MediaStageIntent,
    MediaStageSnapshot, OutputLease, PageRequestDirection, Pane, PaneKind, PaneNode,
    ThumbnailDerivationKind, ThumbnailIntent, ThumbnailKey, ThumbnailPixelTier, ThumbnailReply,
    ThumbnailRequest, ViewEditorIntent, ViewEditorPhase, ViewEditorSnapshot, ViewIntent,
    ViewPhase, ViewSnapshot, WorkMediaGroup, WorkRatingInput, WorkspaceIntent, WorkspaceSnapshot,
    MediaPaneBinding,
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

/// Build a valid multi-chunk ISO BMFF MP4 container (`ftyp` + `moov` + `mdat`) spanning > 2 CAS chunks.
fn generate_multichunk_mp4(total_len: usize, seed: u8) -> Vec<u8> {
    assert!(total_len > CHUNK_SIZE * 2 + 256);
    let mut out = Vec::with_capacity(total_len);
    // ftyp box (24 bytes): isom / mp42
    out.extend_from_slice(&24u32.to_be_bytes());
    out.extend_from_slice(b"ftyp");
    out.extend_from_slice(b"isom");
    out.extend_from_slice(&0x0000_0200u32.to_be_bytes());
    out.extend_from_slice(b"isommp41");
    // Minimal moov box (16 bytes: 8-byte header + 8-byte free box inside)
    out.extend_from_slice(&16u32.to_be_bytes());
    out.extend_from_slice(b"moov");
    out.extend_from_slice(&8u32.to_be_bytes());
    out.extend_from_slice(b"free");
    // mdat box filling the remainder with deterministic verifiable bytes
    let mdat_size = (total_len - out.len()) as u32;
    out.extend_from_slice(&mdat_size.to_be_bytes());
    out.extend_from_slice(b"mdat");
    let body_len = total_len - out.len();
    for i in 0..body_len {
        out.push(((i.wrapping_mul(37) ^ (i >> 8)) as u8).wrapping_add(seed));
    }
    assert_eq!(out.len(), total_len);
    out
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

    // 2. Import 1 real PNG image, 1 real multi-chunk MP4 video, a second multi-chunk MP4 for
    //    grant-revocation verification, plus a file in a separate workspace `"ws-other"`.
    let png_bytes = generate_real_png(96, 64);
    assert!(png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
    let mp4_bytes = generate_multichunk_mp4(CHUNK_SIZE * 2 + 4096, 0x3A);
    let revocable_mp4_bytes = generate_multichunk_mp4(CHUNK_SIZE * 2 + 2048, 0x71);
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

    // 3. Issue workspace file grant for `"ws-p0"`.
    let grant = host
        .grant_file_workspace(WS_P0)
        .expect("grant_file_workspace");

    // 4. Verify input validation & app-private cache isolation, then connect via `connect_daemon`.
    assert_eq!(
        TroveLibrary::connect_daemon(
            platform_sock.clone(),
            Some(management_sock.clone()),
            WS_P0.into(),
            grant.clone(),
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
            grant.clone(),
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
            String::new(),
            app_cache_root.to_str().unwrap().into(),
            LibraryLocation::Local,
        )
        .await
        .err(),
        Some(LibraryError::InvalidInput)
    );

    let daemon_lib = TroveLibrary::connect_daemon(
        platform_sock.clone(),
        Some(management_sock.clone()),
        WS_P0.into(),
        grant.clone(),
        app_cache_root.to_str().unwrap().into(),
        LibraryLocation::Local,
    )
    .await
    .expect("TroveLibrary::connect_daemon");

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

    // 6g. Open BOTH the PNG image and the multi-chunk MP4 video via `open_media_target`
    //     (non-current directory!), read & seek across chunk boundaries, verify exact bytes!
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
    // Read header (chunk 0) and seek across chunk 0 -> chunk 1 boundary!
    // Intentionally leave chunk 2 unread so live deletion test hits UDS FileHttp uncached!
    let mp4_header = read_media_slice(&mp4_media, 0, 64)
        .await
        .expect("read MP4 header");
    assert_eq!(mp4_header, &mp4_bytes[..64]);
    let cross_offset = (CHUNK_SIZE - 32) as u64;
    let mp4_cross = read_media_slice(&mp4_media, cross_offset, 96)
        .await
        .expect("read MP4 across chunk boundary");
    assert_eq!(
        mp4_cross,
        &mp4_bytes[cross_offset as usize..(cross_offset as usize + 96)]
    );

    // 6h. `TroveUiMediaStage`: open Works sequence, navigate across works, reject stale frame.
    let media_stage = ui_app
        .open_media_stage("pane-media-1".into())
        .expect("open_media_stage");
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
    let stage_snap: MediaStageSnapshot = serde_json::from_str(&next_env.json).unwrap();
    assert_eq!(
        stage_snap.current_target.as_ref().map(|t| t.file_id.as_str()),
        Some(mp4_file_id.as_str())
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

    // 8. Mid-stream item deletion (WITHOUT `host.revoke_file_hash()`) and workspace file grant
    //    revocation immediately reject uncached reads on already-open daemon media streams.
    //    (`weft-file-cache` intentionally retains HTTP 403 authorization failures on cache close.)
    let revoke_cache_root = app_cache_root.with_file_name("app-private-cache-revoke");
    let revoke_lib = TroveLibrary::connect_daemon(
        platform_sock.clone(),
        None,
        WS_P0.into(),
        grant.clone(),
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
    assert_eq!(
        read_media_slice(&live_mp4, 0, 64)
            .await
            .expect("read MP4 chunk 0 before delete"),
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
    assert_eq!(
        read_media_slice(&revocable_media, 0, 64)
            .await
            .expect("read revocable chunk 0 before revocation"),
        &revocable_mp4_bytes[..64]
    );

    // Delete MP4 item on daemon WITHOUT calling `host.revoke_file_hash()`.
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
    let chunk2_offset = (CHUNK_SIZE * 2) as u64;
    let deleted_read_err = read_media_slice(&live_mp4, chunk2_offset, 128)
        .await
        .expect_err("reading uncached chunk 2 after Item deletion must fail immediately without revoke_file_hash");
    assert!(
        !matches!(deleted_read_err, MediaError::InvalidInput),
        "expected transport/permission error on deleted item read, got: {deleted_read_err:?}"
    );

    // Revoke workspace file grant -> immediately rejects uncached chunk 2 on revocable MP4!
    assert!(
        host.revoke_file_grant(&grant),
        "revoke_file_grant must succeed"
    );
    let post_revoke_err = read_media_slice(&revocable_media, chunk2_offset, 64)
        .await
        .expect_err("reading uncached chunk after workspace grant revocation must fail immediately");
    assert!(
        !matches!(post_revoke_err, MediaError::InvalidInput),
        "unexpected error class after grant revocation: {post_revoke_err:?}"
    );

    let _ = live_mp4.close().await;
    let _ = revocable_media.close().await;

    let revoke_close = revoke_lib.close().await;
    assert!(
        revoke_close.client_local_drained,
        "revoked UDS client must still drain all local calls/watches cleanly"
    );
    assert_eq!(
        revoke_close.host_closed, None,
        "revoked daemon client must NEVER close external TroveHost"
    );
    assert_eq!(
        revoke_close.first_error,
        Some(LibraryError::Media),
        "first_error records the closed media session's read failure: {revoke_close:?}"
    );
    assert!(
        revoke_close
            .cleanup_errors
            .contains(&LibraryError::PermissionDenied),
        "cleanup_errors must include the cache's retained HTTP 403 PermissionDenied: {revoke_close:?}"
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
