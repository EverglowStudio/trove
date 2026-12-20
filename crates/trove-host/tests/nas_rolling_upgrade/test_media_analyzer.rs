//! Test 3 (`rolling_media_analyzer_continuity_and_self_upgrade`):
//! Covers Plan Acceptance Row 5 against real PostgreSQL + real `Ingress` + real `trove-nas`
//! hosts + real `trove-media-analysis`:
//! 1. Publish test media items into CAS + Catalog via Host A through `Ingress`.
//! 2. Run `trove_media_analysis::sync::run_analysis_cycle` over `Ingress` `platform.sock`
//!    + independent SQLite `StateDb` + RO CAS across live Host A -> Host B cutover
//!      (`epoch e0 -> e0+1` + `ingress-switch green` + Host A exit), asserting zero errors
//!      and full completion on the exact same `StateDb`.
//! 3. Stop analyzer mid-queue via `shutdown_rx`, reopen the exact same `StateDb`
//!    (simulating analyzer self-upgrade), and assert already-committed items are skipped
//!    while all remaining items complete cleanly.

use super::{IsolatedEnv, WAIT, WORKSPACE_ID, is_pid_alive, space, uuid, write_bmp_cas_pair};
use serde_json::json;
use std::{path::PathBuf, time::Duration};
use tokio::sync::watch;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemQuery, ItemQueryScope, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, FILE_TYPE,
        facts::MEDIA_KIND,
        schema::{
            MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_CLARITY_SCORE,
            SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION, ensure_similarity_schema,
        },
    },
};
use trove_host::rolling::IngressClient;
use trove_media_analysis::{
    contract::ANALYSIS_VERSION,
    extract::ExtractConfig,
    state::StateDb,
    sync::{AnalyzerConfig, MediaKindFilter, run_analysis_cycle},
};
use weft_core::client::Client;

pub async fn run() {
    let env = IsolatedEnv::create(None, 64 * 1024 * 1024).await;
    let cas_root = env.data_root.join("cas");
    let cas_objects_root = cas_root.join("objects");

    // Pre-import 26 textured BMP objects (13 horizontally-mirrored pairs) into CAS before starting
    // Host A so Host A/B see them cleanly read-only in CAS.
    // Part A publishes 16 files (8 pairs) for live cutover continuity.
    // Part B publishes 10 files (5 pairs) for mid-queue self-upgrade resume.
    let bmp_tmp = env.root.join("bmps");
    std::fs::create_dir_all(&bmp_tmp).unwrap();
    let mut part_a_blobs: Vec<(String, u64, String)> = Vec::new();
    for pair_idx in 0..8usize {
        let ((h1, s1), (h2, s2)) = write_bmp_cas_pair(
            &bmp_tmp,
            &cas_root,
            &format!("cutover_p{pair_idx}"),
            pair_idx,
        );
        part_a_blobs.push((h1, s1, format!("cutover_p{pair_idx}_a.bmp")));
        part_a_blobs.push((h2, s2, format!("cutover_p{pair_idx}_b.bmp")));
    }
    let mut part_b_blobs: Vec<(String, u64, String)> = Vec::new();
    for pair_idx in 0..5usize {
        let ((h1, s1), (h2, s2)) = write_bmp_cas_pair(
            &bmp_tmp,
            &cas_root,
            &format!("upgrade_p{pair_idx}"),
            100 + pair_idx,
        );
        part_b_blobs.push((h1, s1, format!("upgrade_p{pair_idx}_a.bmp")));
        part_b_blobs.push((h2, s2, format!("upgrade_p{pair_idx}_b.bmp")));
    }

    // Boot REAL `trove-nas ingress` + REAL `trove-nas run` Host A (blue) + Standby Host B (green)!
    let nas_bin = PathBuf::from(env!("CARGO_BIN_EXE_trove-nas"));
    let build_a_bin = env.stage_build_binary("analyzer-build-a", &nas_bin);
    let build_b_bin = env.stage_build_binary("analyzer-build-b", &nas_bin);

    let (ingress, ingress_ep) = env.spawn_ingress("blue").await;
    let (host_a, _) = env
        .spawn_real_trove_nas_host(&build_a_bin, "blue", false, "sha256:analyzer-build-a", None)
        .await;
    let host_a_pid = host_a.pid();
    let st_a = env.host_status("blue").await;
    assert_eq!(st_a.role, "active");
    let epoch_a = st_a.writer_epoch;

    let (host_b, _) = env
        .spawn_real_trove_nas_host(&build_b_bin, "green", true, "sha256:analyzer-build-b", None)
        .await;
    let st_b = env.host_status("green").await;
    assert_eq!(st_b.role, "standby");
    assert!(st_b.standby_ready);

    // 0) Verify strict least-privilege socket & router isolation (Trove P0 #2 & P1 #14):
    //    (a) `<analyzer_sockets_dir>` contains ONLY `platform.sock` (ZERO `management.sock`),
    //        and `<client_sockets_dir>` contains ONLY `management.sock`.
    //    (b) Calling `trove.nas.v1.Rollout/Host` or `AccountPrivateService` through
    //        `<analyzer_sockets_dir>/platform.sock` MUST be rejected (`Unimplemented`).
    let analyzer_entries: Vec<String> = std::fs::read_dir(&env.analyzer_sockets_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        analyzer_entries,
        vec!["platform.sock"],
        "analyzer socket directory must expose ONLY platform.sock"
    );
    let client_entries: Vec<String> = std::fs::read_dir(&env.client_sockets_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        client_entries,
        vec!["management.sock"],
        "client socket directory must expose ONLY management.sock"
    );
    assert_eq!(
        ingress_ep.platform_socket,
        env.analyzer_sockets_dir.join("platform.sock")
    );
    let rollout_err = match trove_host::nas_rollout::Command::HostStatus
        .execute(ingress_ep.platform_socket.clone())
        .await
    {
        Err(err) => err,
        Ok(_) => panic!("Rollout/Host MUST NOT be reachable on analyzer platform.sock"),
    };
    assert_eq!(
        rollout_err.code,
        connectrpc::ErrorCode::Unimplemented,
        "Rollout/Host on analyzer socket must fail with Unimplemented: {rollout_err}"
    );
    let analyzer_probe_client = Client::unix(ingress_ep.platform_socket.to_str().unwrap())
        .expect("connect analyzer socket for negative AccountPrivateService probe");
    let (private_transport, private_cfg) = analyzer_probe_client
        .connection()
        .expect("analyzer socket connection");
    let private_client =
        weft_account_private::proto::weft::account_private::v1::AccountPrivateServiceClient::new(
            private_transport,
            private_cfg,
        );
    let private_err = private_client
        .private_page(Default::default())
        .await
        .expect_err("AccountPrivateService MUST NOT be reachable on analyzer platform.sock");
    assert_eq!(
        private_err.code,
        connectrpc::ErrorCode::Unimplemented,
        "AccountPrivateService on analyzer socket must fail with Unimplemented: {private_err}"
    );
    analyzer_probe_client.close().await;

    // 1) Initialize Catalog + similarity schema and publish Part A's 16 media items via Ingress!
    let observer_client =
        Client::unix(ingress_ep.platform_socket.to_str().unwrap()).expect("observer UDS client");
    let seed_lib = Library::new(observer_client.clone(), WORKSPACE_ID);
    super::ensure_catalog_initialized(&seed_lib).await;
    ensure_similarity_schema(&seed_lib).await.unwrap();

    let part_a_ids = publish_represented_images(&seed_lib, "parta", &part_a_blobs).await;
    assert_eq!(part_a_ids.len(), 16);
    let head_before_cycle1 = observer_client.item_state(space()).await.unwrap().head;

    // 2) Run `trove-media-analysis` through `Ingress` `platform.sock` across live Host A -> Host B cutover!
    let state_db_path = env.root.join("media_analysis.sqlite");
    let analyzer_client =
        Client::unix(ingress_ep.platform_socket.to_str().unwrap()).expect("analyzer UDS client");
    let mut state = StateDb::open(&state_db_path).expect("open analyzer StateDb");
    let cfg_part_a = AnalyzerConfig {
        cas_root: cas_objects_root.clone(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 1,
        batch_interval_ms: 250,
        cluster_every: 2,
        extract: ExtractConfig::default(),
        dry_run: false,
    };

    let (_shutdown_tx_1, mut shutdown_rx_1) = watch::channel(false);
    let cycle1_task = tokio::spawn({
        let client = analyzer_client.clone();
        let cfg = cfg_part_a.clone();
        async move {
            let lib = Library::new(client, WORKSPACE_ID);
            let res = run_analysis_cycle(&lib, &mut state, &cfg, &mut shutdown_rx_1).await;
            (state, res)
        }
    });

    // Wait deterministically until the analyzer flushes its first Lane 1 batch onto Host A!
    wait_head_advances(&observer_client, head_before_cycle1).await;

    // Execute live Host A -> Host B cutover RIGHT IN THE MIDDLE of Cycle 1!
    let mut ingress_ctrl = IngressClient::connect(&ingress_ep.control_socket)
        .await
        .unwrap();
    assert!(ingress_ctrl.hold(5_000).await.unwrap());

    let prep_a = env
        .rollout_cli(
            Some(&env.slot_platform_socket("blue")),
            &["host-handoff-prepare", "30000"],
            true,
        )
        .await;
    assert_eq!(prep_a["role"], "demoted");
    assert_eq!(prep_a["holds_root_lock"], false);

    let epoch_a_str = epoch_a.to_string();
    let promoted_b = env
        .rollout_cli(
            Some(&env.slot_platform_socket("green")),
            &[
                "host-promote",
                "--expected-prev-epoch",
                &epoch_a_str,
                "--previous-holder-id",
                &st_a.instance_id,
            ],
            true,
        )
        .await;
    let epoch_b = epoch_a + 1;
    assert_eq!(promoted_b["role"], "active");
    assert_eq!(promoted_b["writer_epoch"], epoch_b);

    let sw_green = env
        .rollout_cli(
            None,
            &["ingress-switch", "green", "--hold-ms", "5000"],
            true,
        )
        .await;
    assert_eq!(sw_green["active_slot"], "green");

    // Terminate Host A completely while the analyzer cycle is still running on Host B!
    host_a.stop_graceful(WAIT).await;
    assert!(!is_pid_alive(host_a_pid));

    // Await Cycle 1 completion across the cutover!
    let (mut state, cycle1_res) = tokio::time::timeout(WAIT, cycle1_task)
        .await
        .expect("Cycle 1 timed out across cutover")
        .expect("Cycle 1 task panicked");
    let report1 =
        cycle1_res.expect("Cycle 1 must complete across Host A -> Host B cutover with 0 errors");
    assert!(!report1.cancelled);
    assert_eq!(report1.discovered_files, 16);
    assert_eq!(report1.analyzed_ok, 16);
    assert_eq!(report1.analyzed_errors, 0);
    assert_eq!(report1.lane1_files_flushed, 16);
    assert_eq!(state.summary_counts().unwrap(), (16, 16, 0, 8));
    assert!(state.list_pending_lane1_files(None).unwrap().is_empty());
    assert!(state.list_dirty_clusters().unwrap().is_empty());

    // Verify all 16 files & 8 clusters on Host B through Ingress with 0 schema issues!
    verify_analyzed_items(&seed_lib, &part_a_ids).await;
    assert_eq!(count_alive_clusters(&seed_lib).await, 8);
    assert!(
        seed_lib
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    // 3) Analyzer Self-Upgrade Mid-Queue: publish 10 new images on Host B, interrupt Cycle 2
    //    via `shutdown_rx` mid-queue, close & reopen the exact same `StateDb`, and complete Cycle 3!
    let part_b_ids = publish_represented_images(&seed_lib, "partb", &part_b_blobs).await;
    assert_eq!(part_b_ids.len(), 10);
    let head_before_cycle2 = observer_client.item_state(space()).await.unwrap().head;

    let (shutdown_tx_2, mut shutdown_rx_2) = watch::channel(false);
    let cfg_part_b = AnalyzerConfig {
        cas_root: cas_objects_root.clone(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 1,
        batch_interval_ms: 400,
        cluster_every: 2,
        extract: ExtractConfig::default(),
        dry_run: false,
    };

    let cycle2_task = tokio::spawn({
        let client = analyzer_client.clone();
        let cfg = cfg_part_b.clone();
        async move {
            let lib = Library::new(client, WORKSPACE_ID);
            let res = run_analysis_cycle(&lib, &mut state, &cfg, &mut shutdown_rx_2).await;
            (state, res)
        }
    });

    // Wait deterministically for the first batch of Cycle 2 to commit on Host B, then signal shutdown!
    wait_head_advances(&observer_client, head_before_cycle2).await;
    let _ = shutdown_tx_2.send(true);

    let (state_after_c2, cycle2_res) = tokio::time::timeout(WAIT, cycle2_task)
        .await
        .expect("Cycle 2 graceful shutdown timed out")
        .expect("Cycle 2 task panicked");
    let report2 =
        cycle2_res.expect("mid-queue shutdown_rx must exit gracefully with Ok(CycleReport)");
    assert!(report2.cancelled, "Cycle 2 must report cancelled == true");
    assert!(
        report2.analyzed_ok >= 2 && report2.analyzed_ok < 10,
        "expected mid-queue interruption (2 <= analyzed_ok < 10), got {}",
        report2.analyzed_ok
    );
    assert_eq!(report2.analyzed_errors, 0);
    let committed_in_cycle2 = report2.analyzed_ok;

    // Close old analyzer session cleanly (dropping StateDb checkpoints WAL and releases OS lock).
    drop(state_after_c2);
    analyzer_client.close().await;

    // Reopen fresh analyzer session on the EXACT SAME `StateDb` file (simulating upgraded binary!).
    let upgraded_client = Client::unix(ingress_ep.platform_socket.to_str().unwrap())
        .expect("upgraded analyzer client");
    let upgraded_lib = Library::new(upgraded_client.clone(), WORKSPACE_ID);
    let mut state_upgraded =
        StateDb::open(&state_db_path).expect("reopen StateDb after self-upgrade shutdown");
    assert_eq!(
        state_upgraded.summary_counts().unwrap().1,
        16 + committed_in_cycle2
    );

    let cfg_cycle3 = AnalyzerConfig {
        cas_root: cas_objects_root,
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_shutdown_tx_3, mut shutdown_rx_3) = watch::channel(false);
    let report3 = run_analysis_cycle(
        &upgraded_lib,
        &mut state_upgraded,
        &cfg_cycle3,
        &mut shutdown_rx_3,
    )
    .await
    .expect("resumed upgraded analyzer cycle must complete cleanly");
    assert!(!report3.cancelled);
    assert_eq!(
        report3.analyzed_ok,
        10 - committed_in_cycle2,
        "upgraded analyzer must skip already-committed items and analyze ONLY the remaining {}",
        10 - committed_in_cycle2
    );
    assert_eq!(report3.analyzed_errors, 0);
    assert_eq!(state_upgraded.summary_counts().unwrap(), (26, 26, 0, 13));
    assert!(
        state_upgraded
            .list_pending_lane1_files(None)
            .unwrap()
            .is_empty()
    );
    assert!(state_upgraded.list_dirty_clusters().unwrap().is_empty());

    // Final verification in PG via Host B through Ingress!
    verify_analyzed_items(&seed_lib, &part_b_ids).await;
    assert_eq!(count_alive_clusters(&seed_lib).await, 13);
    assert!(
        seed_lib
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(state_upgraded);
    drop(upgraded_lib);
    drop(seed_lib);
    drop(ingress_ctrl);
    upgraded_client.close().await;
    observer_client.close().await;
    host_b.stop_graceful(WAIT).await;
    ingress.stop_graceful(WAIT).await;

    println!(
        "MEDIA_ANALYZER_CONTINUITY_VERIFIED={}",
        json!({
            "cycle1_cutover_analyzed_ok": report1.analyzed_ok,
            "cycle1_clusters": 8,
            "cycle2_mid_queue_analyzed_ok": committed_in_cycle2,
            "cycle3_resumed_analyzed_ok": report3.analyzed_ok,
            "total_files": 26,
            "total_clusters": 13,
            "errors": 0,
        })
    );
}

async fn publish_represented_images(
    lib: &Library,
    prefix: &str,
    blobs: &[(String, u64, String)],
) -> Vec<(String, String)> {
    let mut muts = Vec::new();
    for (idx, (hash, size, title)) in blobs.iter().enumerate() {
        let file_temp = format!("{prefix}_f_{idx}");
        let art_temp = format!("{prefix}_a_{idx}");
        muts.push(ItemMutation::Create {
            temp_id: art_temp.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: format!("artifact:{title}"),
            properties: ItemProperties::new(),
            file: None,
        });
        let mut props = ItemProperties::new();
        props.insert(MEDIA_KIND.into(), "image".into());
        muts.push(ItemMutation::Create {
            temp_id: file_temp.clone(),
            kind: ItemContentKind::File,
            types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
            title: title.clone(),
            properties: props,
            file: Some(ItemFile {
                hash: hash.clone(),
                size: *size,
                media_type: "image/bmp".into(),
            }),
        });
        let mut edge_props = ItemProperties::new();
        edge_props.insert(MEDIA_KIND.into(), "image".into());
        muts.push(ItemMutation::Link {
            temp_id: format!("{prefix}_rep_{idx}"),
            parent: ItemRef::Temp(art_temp),
            child: ItemRef::Temp(file_temp),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: title.clone(),
            order: ItemOrderTarget::End,
            properties: edge_props,
        });
    }
    let applied = lib.apply(uuid(), None, muts).await.unwrap();
    blobs
        .iter()
        .enumerate()
        .map(|(idx, (hash, _, _))| {
            (
                applied.created_items[&format!("{prefix}_f_{idx}")].clone(),
                hash.clone(),
            )
        })
        .collect()
}

async fn wait_head_advances(client: &Client, initial_head: u64) {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(state) = client.item_state(space()).await
                && state.head > initial_head
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for analyzer CRDT flush to advance item head");
}

async fn verify_analyzed_items(lib: &Library, items: &[(String, String)]) {
    for (item_id, expected_hash) in items {
        let item = lib.get(item_id.clone()).await.unwrap();
        assert_eq!(
            item.properties
                .get(MEDIA_ANALYZED_HASH)
                .and_then(|v| v.as_str()),
            Some(expected_hash.as_str())
        );
        assert_eq!(
            item.properties
                .get(MEDIA_ANALYSIS_VERSION)
                .and_then(|v| v.as_i64()),
            Some(ANALYSIS_VERSION)
        );
        assert!(item.properties.contains_key(MEDIA_CLARITY_SCORE));
    }
}

async fn count_alive_clusters(lib: &Library) -> usize {
    let page = lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    let alive: Vec<_> = page.entries.into_iter().filter(|e| e.item.alive).collect();
    for cluster in &alive {
        let edges = lib
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: cluster.item.id.clone(),
                        relation: SIMILARITY_MEMBER_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                String::new(),
                64,
            )
            .await
            .unwrap();
        let live_members = edges
            .entries
            .iter()
            .filter(|e| e.edge.as_ref().is_some_and(|edge| edge.alive))
            .count();
        assert_eq!(
            live_members, 2,
            "each mirror pair cluster must have 2 live members"
        );
    }
    alive.len()
}
