#![cfg(unix)]
//! Real Unix Domain Socket contract verifying `trove_host::analyzer_platform_router`
//! exposes `ItemService::ChangeSummaryPage` with workspace scoping and drives
//! `trove-media-analysis` through Full -> Incremental -> Idle cycles.

use std::path::Path;
use tokio::sync::watch;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemReadVersion,
    ItemRef, Library,
    catalog::{ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, FILE_TYPE, facts::MEDIA_KIND},
};
use trove_host::analyzer_platform_router;
use trove_media_analysis::{
    extract::ExtractConfig,
    state::StateDb,
    sync::{AnalyzerConfig, DiscoveryMode, MediaKindFilter, run_analysis_cycle},
};
use weft_core::{
    CancellationToken, client::Client, rpc::configured_service, server::serve_unix_service,
    service::Owner,
};

fn write_bmp_cas(cas_root: &Path, seed: u8) -> (String, u64) {
    let (w, h) = (128u32, 128u32);
    let row_bytes = (w * 3) as usize;
    let pixel_bytes = row_bytes * h as usize;
    let file_size = 54 + pixel_bytes;
    let mut bmp = Vec::with_capacity(file_size);
    // 14-byte BITMAPFILEHEADER
    bmp.extend_from_slice(b"BM");
    bmp.extend_from_slice(&(file_size as u32).to_le_bytes());
    bmp.extend_from_slice(&0u32.to_le_bytes());
    bmp.extend_from_slice(&54u32.to_le_bytes());
    // 40-byte BITMAPINFOHEADER
    bmp.extend_from_slice(&40u32.to_le_bytes());
    bmp.extend_from_slice(&(w as i32).to_le_bytes());
    bmp.extend_from_slice(&(h as i32).to_le_bytes());
    bmp.extend_from_slice(&1u16.to_le_bytes());
    bmp.extend_from_slice(&24u16.to_le_bytes());
    bmp.extend_from_slice(&0u32.to_le_bytes());
    bmp.extend_from_slice(&(pixel_bytes as u32).to_le_bytes());
    bmp.extend_from_slice(&2835i32.to_le_bytes());
    bmp.extend_from_slice(&2835i32.to_le_bytes());
    bmp.extend_from_slice(&0u32.to_le_bytes());
    bmp.extend_from_slice(&0u32.to_le_bytes());
    for y in 0..h as usize {
        let fy = y as f64 / h as f64;
        for x in 0..w as usize {
            let fx = x as f64 / w as f64;
            let v = (128.0
                + 50.0 * (fx * (6.0 + f64::from(seed)) + fy * 4.0).sin()
                + 35.0 * (fx * 9.0 - fy * (5.0 + f64::from(seed))).cos())
            .round()
            .clamp(10.0, 245.0) as u8;
            bmp.extend_from_slice(&[v, v, v]);
        }
    }
    let hash = blake3::hash(&bmp).to_hex().to_string();
    let dir = cas_root.join(&hash[0..2]).join(&hash[2..4]);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(&hash), &bmp).unwrap();
    (hash, bmp.len() as u64)
}

fn push_represented_image(
    mutations: &mut Vec<ItemMutation>,
    temp_id: &str,
    title: &str,
    hash: &str,
    size: u64,
) {
    let art = format!("art_{temp_id}");
    mutations.push(ItemMutation::Create {
        temp_id: art.clone(),
        kind: ItemContentKind::Metadata,
        types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
        title: format!("art:{title}"),
        properties: ItemProperties::new(),
        file: None,
    });
    mutations.push(ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: title.into(),
        properties: [(MEDIA_KIND.into(), "image".into())].into(),
        file: Some(ItemFile {
            hash: hash.into(),
            size,
            media_type: "image/bmp".into(),
        }),
    });
    mutations.push(ItemMutation::Link {
        temp_id: format!("rep_{temp_id}"),
        parent: ItemRef::Temp(art),
        child: ItemRef::Temp(temp_id.into()),
        relation: ARTIFACT_FILE_RELATION.into(),
        types: Vec::new(),
        name: String::new(),
        properties: [(MEDIA_KIND.into(), "image".into())].into(),
        order: ItemOrderTarget::End,
    });
}

#[tokio::test]
async fn analyzer_platform_router_serves_change_summary_page_and_incremental_cycles() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h1, s1) = write_bmp_cas(&cas_root, 1);
    let (h2, s2) = write_bmp_cas(&cas_root, 5);

    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("analyzer_uds.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "ws-analyzer-uds";
    let direct_lib = Library::local(owner.clone(), workspace_id);
    direct_lib.catalog().initialize().await.unwrap();

    let mut seed = Vec::new();
    push_represented_image(&mut seed, "f1", "img1.bmp", &h1, s1);
    let seeded = direct_lib.apply("seed-1".into(), None, seed).await.unwrap();
    let v_after_seed = ItemReadVersion::from(&seeded.state);

    let socket_path = tmp.path().join("analyzer-platform.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let stop = CancellationToken::new();
    let router = analyzer_platform_router(owner.clone(), workspace_id);
    let server_task = tokio::spawn(serve_unix_service(
        listener,
        configured_service(router),
        stop.clone(),
    ));

    let client = Client::unix(socket_path.to_str().unwrap()).unwrap();
    let uds_lib = Library::new(client.clone(), workspace_id);

    // Cross-workspace `change_summary_page` must be denied by `analyzer_platform_router`.
    let other_ws_lib = Library::new(client, "ws-unauthorized");
    let denied = other_ws_lib
        .change_summary_page(
            v_after_seed.clone(),
            v_after_seed.clone(),
            None,
            true,
            false,
        )
        .await
        .expect_err("unauthorized workspace must be rejected");
    assert_eq!(denied.code, connectrpc::ErrorCode::PermissionDenied);

    let mut state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);

    // 1. Initial Full scan over real `analyzer_platform_router` UDS.
    let r1 = run_analysis_cycle(&uds_lib, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r1.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r1.discovered_files, 1);
    assert_eq!(r1.analyzed_ok, 1);
    assert_eq!(r1.lane1_files_flushed, 1);

    // 2. Add a second image -> Incremental over `ChangeSummaryPage` RPC!
    let mut add = Vec::new();
    push_represented_image(&mut add, "f2", "img2.bmp", &h2, s2);
    let added = direct_lib.apply("seed-2".into(), None, add).await.unwrap();
    let v_after_add = ItemReadVersion::from(&added.state);

    // Direct check of `Library::change_summary_page` over `analyzer_platform_router`.
    let page = uds_lib
        .change_summary_page(
            v_after_seed,
            v_after_add.clone(),
            Some(v_after_add.change_head),
            true,
            false,
        )
        .await
        .unwrap();
    assert!(page.available);
    assert_eq!(page.through, Some(v_after_add));
    assert!(page.summary.unwrap().files_changed);

    let r2 = run_analysis_cycle(&uds_lib, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r2.discovered_files, 2);
    assert_eq!(r2.analyzed_ok, 1);
    assert_eq!(r2.lane1_files_flushed, 1);

    // 3. Follow-up after Lane 1 write -> Incremental with 0 candidates.
    let r3 = run_analysis_cycle(&uds_lib, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r3.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r3.candidate_files, 0);
    assert_eq!(r3.files_changed, 0);

    // 4. Steady state -> Idle.
    let r4 = run_analysis_cycle(&uds_lib, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r4.discovery_mode, DiscoveryMode::Idle);
    assert_eq!(r4.summary_pages, 0);
    assert_eq!(r4.discovered_files, 2);

    drop(uds_lib);
    drop(other_ws_lib);
    drop(direct_lib);
    stop.cancel();
    let _ = server_task.await;
    owner.close().await.unwrap();
}
