//! Integration tests for `trove-media-analysis` incremental discovery, idle-cycle
//! optimization, cluster drift/ignore detection, retry-due scheduling, and watermark
//! invalidation over both direct `Library` and real Unix Domain Socket `ItemService`.

use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::{Notify, watch};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemPredicate,
    ItemProperties, ItemQuery, ItemQueryScope, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, EXTERNAL_ID_PROPERTY, ExternalId,
        FILE_TYPE, SOURCE_PROPERTY,
        facts::MEDIA_KIND,
        schema::{
            SIM_ALGO_VERSION, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM, SIM_IGNORE_SIGNATURE,
            SIM_IGNORED_AT_MS, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_BAND, SIM_SAVINGS_UNDER_50MB, SIM_TIER,
            SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE, SIMILARITY_IGNORE_NAMESPACE,
            SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION, ensure_similarity_schema,
            sim_ignore_signature,
        },
    },
};
use trove_media_analysis::{
    contract::{ALGO_VERSION, ANALYSIS_VERSION, MediaKind, SIMILARITY_SOURCE},
    extract::{AnalyzedMedia, ExtractConfig, VpdqFrame, VpdqTrack, encode_vpdq_blob},
    pdq::PdqHash,
    state::{
        DiscoveredFileRow, DiscoveryWatermark, SchemaVerifiedMarker, StateDb, current_epoch_ms,
    },
    sync::{
        AnalyzerConfig, DiscoveryMode, MediaKindFilter, SyncError, discover_files,
        run_analysis_cycle,
    },
};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{
        ItemPropertyMutation, ItemPropertyValue, ItemSpaceKey, PROPERTY_SCHEMA_TYPE,
        RELATION_SCHEMA_TYPE, TYPE_SCHEMA_TYPE, schema::SchemaSet,
    },
    proto::weft::items::v1 as pb,
    rpc::{Handler, configured_service},
    server::serve_unix_service,
    service::Owner,
};

// ---------------------------------------------------------------------------
// Deterministic fixtures & instrumented UDS ItemService server
// ---------------------------------------------------------------------------

#[derive(Default)]
struct RpcCounters {
    state_calls: AtomicUsize,
    change_summary_page_calls: AtomicUsize,
    full_scan_queries: AtomicUsize,
    candidate_queries: AtomicUsize,
    cluster_or_ignore_queries: AtomicUsize,
    schema_queries: AtomicUsize,
    other_queries: AtomicUsize,
    get_calls: AtomicUsize,
    query_page_calls: AtomicUsize,
}

impl RpcCounters {
    fn reset(&self) {
        self.state_calls.store(0, Ordering::SeqCst);
        self.change_summary_page_calls.store(0, Ordering::SeqCst);
        self.full_scan_queries.store(0, Ordering::SeqCst);
        self.candidate_queries.store(0, Ordering::SeqCst);
        self.cluster_or_ignore_queries.store(0, Ordering::SeqCst);
        self.schema_queries.store(0, Ordering::SeqCst);
        self.other_queries.store(0, Ordering::SeqCst);
        self.get_calls.store(0, Ordering::SeqCst);
        self.query_page_calls.store(0, Ordering::SeqCst);
    }

    fn snapshot(&self) -> (usize, usize, usize, usize, usize, usize, usize, usize) {
        (
            self.state_calls.load(Ordering::SeqCst),
            self.change_summary_page_calls.load(Ordering::SeqCst),
            self.full_scan_queries.load(Ordering::SeqCst),
            self.candidate_queries.load(Ordering::SeqCst),
            self.cluster_or_ignore_queries.load(Ordering::SeqCst),
            self.schema_queries.load(Ordering::SeqCst),
            self.get_calls.load(Ordering::SeqCst),
            self.query_page_calls.load(Ordering::SeqCst),
        )
    }
}

fn contains_bytes(haystack: &[u8], needle: &str) -> bool {
    let n = needle.as_bytes();
    !n.is_empty() && haystack.windows(n.len()).any(|w| w == n)
}

fn predicate_has_ids(pred: &ItemPredicate) -> bool {
    match pred {
        ItemPredicate::Ids { ids } => !ids.is_empty(),
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            predicates.iter().any(predicate_has_ids)
        }
        ItemPredicate::Not { predicate } => predicate_has_ids(predicate),
        _ => false,
    }
}

type AsyncHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

struct InstrumentedUdsServer {
    library: Library,
    counters: Arc<RpcCounters>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl InstrumentedUdsServer {
    async fn start(
        socket_path: &Path,
        owner: Arc<Owner>,
        workspace_id: &str,
        block_full_scan_page2: Option<(Arc<Notify>, watch::Sender<bool>)>,
    ) -> Self {
        Self::start_with_hook(
            socket_path,
            owner,
            workspace_id,
            block_full_scan_page2,
            None,
        )
        .await
    }

    async fn start_with_hook(
        socket_path: &Path,
        owner: Arc<Owner>,
        workspace_id: &str,
        block_full_scan_page2: Option<(Arc<Notify>, watch::Sender<bool>)>,
        after_first_cluster_hydration_query: Option<AsyncHook>,
    ) -> Self {
        let counters = Arc::new(RpcCounters::default());
        let hydration_hook_state = after_first_cluster_hydration_query
            .map(|hook| (Arc::new(AtomicBool::new(false)), hook));
        let handler = Handler::for_workspace(owner, false, "trove", workspace_id.to_owned());
        let mut rpc_router =
            pb::ItemServiceExt::register(Arc::new(handler.clone()), connectrpc::Router::new())
                .allow_overrides();

        // Intercept `State`.
        {
            let counters = Arc::clone(&counters);
            let inner = handler.clone();
            rpc_router = rpc_router.route_view::<_, pb::ItemSpaceKeyView<'static>>(
                pb::ITEM_SERVICE_SERVICE_NAME,
                "State",
                connectrpc::view_handler_fn(move |ctx, req, format| {
                    let counters = Arc::clone(&counters);
                    let inner = inner.clone();
                    async move {
                        counters.state_calls.fetch_add(1, Ordering::SeqCst);
                        let sreq = connectrpc::ServiceRequest::<pb::ItemSpaceKey>::from_parts(
                            req.reborrow(),
                            req.bytes(),
                        );
                        pb::ItemService::state(&inner, ctx, sreq)
                            .await?
                            .encode::<pb::SpaceState>(format)
                    }
                }),
            );
        }

        // Intercept `ChangeSummaryPage`.
        {
            let counters = Arc::clone(&counters);
            let inner = handler.clone();
            rpc_router = rpc_router.route_view::<_, pb::ItemChangeSummaryPageRequestView<'static>>(
                pb::ITEM_SERVICE_SERVICE_NAME,
                "ChangeSummaryPage",
                connectrpc::view_handler_fn(move |ctx, req, format| {
                    let counters = Arc::clone(&counters);
                    let inner = inner.clone();
                    async move {
                        counters
                            .change_summary_page_calls
                            .fetch_add(1, Ordering::SeqCst);
                        let sreq =
                            connectrpc::ServiceRequest::<pb::ItemChangeSummaryPageRequest>::from_parts(
                                req.reborrow(),
                                req.bytes(),
                            );
                        pb::ItemService::change_summary_page(&inner, ctx, sreq)
                            .await?
                            .encode::<pb::ItemChangeSummaryPageResponse>(format)
                    }
                }),
            );
        }

        // Intercept `Query`.
        {
            let counters = Arc::clone(&counters);
            let inner = handler.clone();
            let block_p2 = block_full_scan_page2.clone();
            let hydration_hook = hydration_hook_state.clone();
            rpc_router = rpc_router.route_view::<_, pb::QueryRequestView<'static>>(
                pb::ITEM_SERVICE_SERVICE_NAME,
                "Query",
                connectrpc::view_handler_fn(move |ctx, req, format| {
                    let counters = Arc::clone(&counters);
                    let inner = inner.clone();
                    let block_p2 = block_p2.clone();
                    let hydration_hook = hydration_hook.clone();
                    async move {
                        let sreq = connectrpc::ServiceRequest::<pb::QueryRequest>::from_parts(
                            req.reborrow(),
                            req.bytes(),
                        );
                        let raw = sreq.bytes();
                        let owned = sreq.to_owned_message();
                        let has_ids = serde_json::from_str::<ItemQuery>(&owned.query_json)
                            .ok()
                            .is_some_and(|q| predicate_has_ids(&q.predicate));
                        let is_cluster_query = contains_bytes(raw, SIMILARITY_CLUSTER_TYPE);

                        if contains_bytes(raw, TYPE_SCHEMA_TYPE)
                            || contains_bytes(raw, PROPERTY_SCHEMA_TYPE)
                            || contains_bytes(raw, RELATION_SCHEMA_TYPE)
                        {
                            counters.schema_queries.fetch_add(1, Ordering::SeqCst);
                        } else if is_cluster_query
                            || contains_bytes(raw, SIMILARITY_IGNORE_TYPE)
                            || contains_bytes(raw, SIMILARITY_MEMBER_RELATION)
                        {
                            counters
                                .cluster_or_ignore_queries
                                .fetch_add(1, Ordering::SeqCst);
                        } else if contains_bytes(raw, FILE_TYPE)
                            && contains_bytes(raw, ARTIFACT_FILE_RELATION)
                        {
                            if has_ids {
                                counters.candidate_queries.fetch_add(1, Ordering::SeqCst);
                            } else {
                                counters.full_scan_queries.fetch_add(1, Ordering::SeqCst);
                                if !owned.after.is_empty()
                                    && let Some((notify, shutdown_tx)) = block_p2
                                {
                                    let _ = shutdown_tx.send(true);
                                    notify.notified().await;
                                }
                            }
                        } else {
                            counters.other_queries.fetch_add(1, Ordering::SeqCst);
                        }

                        let resp = pb::ItemService::query(&inner, ctx, sreq)
                            .await?
                            .encode::<pb::ItemList>(format)?;
                        if is_cluster_query
                            && let Some((fired, hook)) = hydration_hook
                            && fired
                                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                                .is_ok()
                        {
                            hook().await;
                        }
                        Ok(resp)
                    }
                }),
            );
        }

        // Intercept `Get`.
        {
            let counters = Arc::clone(&counters);
            let inner = handler.clone();
            rpc_router = rpc_router.route_view::<_, pb::ItemKeyView<'static>>(
                pb::ITEM_SERVICE_SERVICE_NAME,
                "Get",
                connectrpc::view_handler_fn(move |ctx, req, format| {
                    let counters = Arc::clone(&counters);
                    let inner = inner.clone();
                    async move {
                        counters.get_calls.fetch_add(1, Ordering::SeqCst);
                        let sreq = connectrpc::ServiceRequest::<pb::ItemKey>::from_parts(
                            req.reborrow(),
                            req.bytes(),
                        );
                        pb::ItemService::get(&inner, ctx, sreq)
                            .await?
                            .encode::<pb::Item>(format)
                    }
                }),
            );
        }

        // Intercept `QueryPage`.
        {
            let counters = Arc::clone(&counters);
            let inner = handler.clone();
            rpc_router = rpc_router.route_view::<_, pb::QueryPageRequestView<'static>>(
                pb::ITEM_SERVICE_SERVICE_NAME,
                "QueryPage",
                connectrpc::view_handler_fn(move |ctx, req, format| {
                    let counters = Arc::clone(&counters);
                    let inner = inner.clone();
                    async move {
                        let sreq = connectrpc::ServiceRequest::<pb::QueryPageRequest>::from_parts(
                            req.reborrow(),
                            req.bytes(),
                        );
                        let raw = sreq.bytes();
                        if contains_bytes(raw, TYPE_SCHEMA_TYPE)
                            || contains_bytes(raw, PROPERTY_SCHEMA_TYPE)
                            || contains_bytes(raw, RELATION_SCHEMA_TYPE)
                        {
                            counters.schema_queries.fetch_add(1, Ordering::SeqCst);
                        }
                        counters.query_page_calls.fetch_add(1, Ordering::SeqCst);
                        pb::ItemService::query_page(&inner, ctx, sreq)
                            .await?
                            .encode::<pb::QueryPageResult>(format)
                    }
                }),
            );
        }

        let listener = tokio::net::UnixListener::bind(socket_path).unwrap();
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve_unix_service(
            listener,
            configured_service(rpc_router),
            stop.clone(),
        ));
        let client = Client::unix(socket_path.to_str().unwrap()).unwrap();
        let library = Library::new(client, workspace_id);
        Self {
            library,
            counters,
            stop,
            task,
        }
    }

    async fn shutdown(self) {
        drop(self.library);
        self.stop.cancel();
        let _ = self.task.await;
    }
}

fn write_cas_bytes(cas_root: &Path, bytes: &[u8]) -> (String, u64) {
    let hash = blake3::hash(bytes).to_hex().to_string();
    let dir = cas_root.join(&hash[0..2]).join(&hash[2..4]);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(&hash), bytes).unwrap();
    (hash, bytes.len() as u64)
}

fn write_cas_file(cas_root: &Path, path: &Path) -> (String, u64) {
    let bytes = std::fs::read(path).unwrap();
    write_cas_bytes(cas_root, &bytes)
}

fn make_textured_scene(width: usize, height: usize, variant: usize) -> Vec<u8> {
    let mut img = vec![0u8; width * height];
    let phase_x = 5.0 + (variant as f64) * 3.1;
    let phase_y = 3.0 + (variant as f64) * 2.3;
    for y in 0..height {
        let fy = y as f64 / height as f64;
        for x in 0..width {
            let fx = x as f64 / width as f64;
            let mut val = 120.0
                + 58.0 * (fx * phase_x + fy * phase_y).sin()
                + 38.0 * (fx * (phase_x + 4.0) - fy * (phase_y + 3.0)).cos();
            if ((x + variant * 17) % 29) < 7 && ((y + variant * 11) % 23) < 9 {
                val += 45.0;
            }
            if x > width / 4 && x < (width * 3) / 4 && y > height / 5 && y < (height * 4) / 5 {
                val += 28.0 * (fx - 0.5);
            }
            img[y * width + x] = val.round().clamp(8.0, 248.0) as u8;
        }
    }
    img
}

fn flip_horizontal(src: &[u8], width: usize, height: usize) -> Vec<u8> {
    let mut out = vec![0u8; width * height];
    for y in 0..height {
        for x in 0..width {
            out[y * width + (width - 1 - x)] = src[y * width + x];
        }
    }
    out
}

fn write_png_cas(
    tmp: &Path,
    cas_root: &Path,
    name: &str,
    variant: usize,
    mirrored: bool,
) -> (String, u64) {
    let (w, h) = (160usize, 120usize);
    let mut buf = make_textured_scene(w, h, variant);
    if mirrored {
        buf = flip_horizontal(&buf, w, h);
    }
    let path = tmp.join(format!("{name}.png"));
    image::GrayImage::from_raw(w as u32, h as u32, buf)
        .unwrap()
        .save(&path)
        .unwrap();
    write_cas_file(cas_root, &path)
}

fn push_represented_file(
    mutations: &mut Vec<ItemMutation>,
    temp_id: &str,
    title: &str,
    hash: &str,
    size: u64,
    media_kind: &str,
    media_type: &str,
) {
    let artifact_temp = format!("art_{temp_id}");
    mutations.push(ItemMutation::Create {
        temp_id: artifact_temp.clone(),
        kind: ItemContentKind::Metadata,
        types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
        title: format!("artifact:{title}"),
        properties: ItemProperties::new(),
        file: None,
    });
    mutations.push(ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: title.into(),
        properties: [(MEDIA_KIND.into(), media_kind.into())].into(),
        file: Some(ItemFile {
            hash: hash.into(),
            size,
            media_type: media_type.into(),
        }),
    });
    mutations.push(ItemMutation::Link {
        temp_id: format!("rep_{temp_id}"),
        parent: ItemRef::Temp(artifact_temp),
        child: ItemRef::Temp(temp_id.into()),
        relation: ARTIFACT_FILE_RELATION.into(),
        types: Vec::new(),
        name: String::new(),
        properties: [(MEDIA_KIND.into(), media_kind.into())].into(),
        order: ItemOrderTarget::End,
    });
}

fn synthetic_analyzed(kind: MediaKind, seed: u8) -> AnalyzedMedia {
    let mut bytes = [0u8; 32];
    for (idx, b) in bytes.iter_mut().enumerate() {
        *b = seed.wrapping_mul(31).wrapping_add(idx as u8);
    }
    let pdq = PdqHash::from_bytes(bytes);
    let track = VpdqTrack {
        media_kind: kind,
        duration_ms: if kind == MediaKind::Video { 10_000 } else { 0 },
        crop: [0, 0, 0, 0],
        frames: vec![VpdqFrame {
            t_hs: 0,
            quality: 95,
            hash: pdq,
            flip_y: pdq,
        }],
    };
    let blob = encode_vpdq_blob(&track);
    AnalyzedMedia {
        analysis_version: ANALYSIS_VERSION,
        media_kind: kind,
        fp_algo: kind.fp_algo().to_owned(),
        fp_digest: blake3::hash(&bytes).to_hex().to_string(),
        pdq_hex: pdq.to_hex(),
        crop: track.crop,
        vpdq_blob: blob,
        vpdq_summary_json: r#"{"frames":1}"#.to_owned(),
        frames: track.frames,
        duration_ms: track.duration_ms,
        width: 1280,
        height: 720,
        effective_resolution: 720,
        codec: if kind == MediaKind::Video {
            "h264".into()
        } else {
            "png".into()
        },
        bitrate_bps: 1_000_000,
        fps_milli: if kind == MediaKind::Video { 30_000 } else { 0 },
        clarity_score: 7500,
        clarity_grade: "B".into(),
        clarity_flags: 0,
    }
}

async fn apply_managed_mutation(
    owner: &Arc<Owner>,
    space: ItemSpaceKey,
    cmd_id: &str,
    mutations: Vec<ItemMutation>,
) {
    let cmd_id = cmd_id.to_owned();
    owner
        .storage_changed(move |store| {
            Box::pin(async move {
                let tx = weft_storage::ledger::begin(store.connection())
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                let state = weft_storage::Store::item_state_in_transaction(&tx, &space)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                let (_res, committed) = store
                    .item_mutate_for_publish(
                        &tx,
                        &space,
                        &cmd_id,
                        &state.applied_version,
                        &mutations,
                    )
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                tx.commit()
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                store.publish_committed_items(&space, committed);
                Ok(((), true))
            })
        })
        .await
        .unwrap();
}

async fn find_representation_edge_id(library: &Library, file_id: &str) -> String {
    let parents = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: file_id.to_owned(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemFilter::default().into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 1);
    parents.entries[0].edge.as_ref().unwrap().id.clone()
}

fn alive_projection(
    rows: &[DiscoveredFileRow],
) -> BTreeMap<String, (String, u64, MediaKind, String)> {
    rows.iter()
        .filter(|r| r.alive)
        .map(|r| {
            (
                r.file_item_id.clone(),
                (
                    r.cas_hash.clone(),
                    r.file_size,
                    r.media_kind,
                    r.title.clone(),
                ),
            )
        })
        .collect()
}

async fn assert_matches_fresh_full_scan(
    label: &str,
    library: &Library,
    incremental_state: &StateDb,
    shadow_full_state: &mut StateDb,
    filter: MediaKindFilter,
) {
    let full = discover_files(library, filter).await.unwrap();
    let mut fresh_state = StateDb::open_in_memory().unwrap();
    fresh_state
        .upsert_discovered_files(&full, filter.kinds())
        .unwrap();
    shadow_full_state
        .upsert_discovered_files(&full, filter.kinds())
        .unwrap();

    let inc_rows = incremental_state.list_discovered_files().unwrap();
    let fresh_rows = fresh_state.list_discovered_files().unwrap();
    let shadow_rows = shadow_full_state.list_discovered_files().unwrap();

    assert_eq!(
        alive_projection(&inc_rows),
        alive_projection(&fresh_rows),
        "[{label}] alive discovered_files rows diverged from fresh full scan"
    );

    let to_keyed = |rows: &[DiscoveredFileRow]| {
        rows.iter()
            .map(|r| {
                (
                    r.file_item_id.clone(),
                    (
                        r.cas_hash.clone(),
                        r.file_size,
                        r.media_kind,
                        r.title.clone(),
                        r.alive,
                        r.sync_revision,
                    ),
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        to_keyed(&inc_rows),
        to_keyed(&shadow_rows),
        "[{label}] full row history (alive + dead + sync_revision) diverged from shadow full scan"
    );
}

async fn run_cycle_boxed(
    library: &Library,
    state: &mut StateDb,
    config: &AnalyzerConfig,
    shutdown: &mut watch::Receiver<bool>,
) -> trove_media_analysis::sync::CycleReport {
    Box::pin(run_analysis_cycle(library, state, config, shutdown))
        .await
        .unwrap()
}

// ---------------------------------------------------------------------------
// Test 1: Row-for-row full-scan vs incremental equivalence across all mutations
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn incremental_discovery_matches_full_scan_row_for_row_across_all_mutations() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h_v1, s_v1) = write_cas_bytes(&cas_root, b"synthetic-video-payload-1");
    let (h_v2, s_v2) = write_cas_bytes(&cas_root, b"synthetic-video-payload-2");
    let (h_v3, s_v3) = write_cas_bytes(&cas_root, b"synthetic-video-payload-3");
    let (h_i1, s_i1) = write_cas_bytes(&cas_root, b"synthetic-image-payload-1");
    let (h_i1_new, s_i1_new) = write_cas_bytes(&cas_root, b"synthetic-image-payload-1-updated");
    let (h_i2, s_i2) = write_cas_bytes(&cas_root, b"synthetic-image-payload-2");
    let (h_i3, s_i3) = write_cas_bytes(&cas_root, b"synthetic-image-payload-3");

    let db_url = format!("sqlite:{}", tmp.path().join("equiv.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "incremental-equiv";
    let direct_lib = Library::local(owner.clone(), workspace_id);
    direct_lib.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&direct_lib).await.unwrap();

    let mut seed = Vec::new();
    push_represented_file(
        &mut seed,
        "v1",
        "video_1.mp4",
        &h_v1,
        s_v1,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed,
        "v2",
        "video_2.mp4",
        &h_v2,
        s_v2,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed,
        "i1",
        "image_1.png",
        &h_i1,
        s_i1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut seed,
        "i2",
        "image_2.png",
        &h_i2,
        s_i2,
        "image",
        "image/png",
    );
    let seeded = direct_lib
        .apply("seed-equiv".into(), None, seed)
        .await
        .unwrap();
    let id_v1 = seeded.created_items["v1"].clone();
    let art_v1 = seeded.created_items["art_v1"].clone();
    let id_v2 = seeded.created_items["v2"].clone();
    let id_i1 = seeded.created_items["i1"].clone();
    let id_i2 = seeded.created_items["i2"].clone();

    let uds = InstrumentedUdsServer::start(
        &tmp.path().join("equiv.sock"),
        owner.clone(),
        workspace_id,
        None,
    )
    .await;

    let mut state = StateDb::open_in_memory().unwrap();
    let mut shadow_full = StateDb::open_in_memory().unwrap();
    // Pre-populate unique analyzed CAS rows so discovery cycles focus purely on
    // discovery + Lane 1 sync without spawning external media processes.
    for (idx, (hash, kind)) in [
        (&h_v1, MediaKind::Video),
        (&h_v2, MediaKind::Video),
        (&h_v3, MediaKind::Video),
        (&h_i1, MediaKind::Image),
        (&h_i1_new, MediaKind::Image),
        (&h_i2, MediaKind::Image),
        (&h_i3, MediaKind::Image),
    ]
    .into_iter()
    .enumerate()
    {
        state
            .record_cas_success(hash, &synthetic_analyzed(kind, (idx + 1) as u8))
            .unwrap();
    }

    let cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::All,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);

    // 1. Initial full scan over UDS.
    let r0 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r0.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r0.discovered_files, 4);
    assert_matches_fresh_full_scan(
        "initial",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 2. Add new video (v3) + new image (i3) -> Incremental!
    let mut add_muts = Vec::new();
    push_represented_file(
        &mut add_muts,
        "v3",
        "video_3.mp4",
        &h_v3,
        s_v3,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut add_muts,
        "i3",
        "image_3.png",
        &h_i3,
        s_i3,
        "image",
        "image/png",
    );
    let added = direct_lib
        .apply("add-v3-i3".into(), None, add_muts)
        .await
        .unwrap();
    let id_v3 = added.created_items["v3"].clone();
    let art_v3 = added.created_items["art_v3"].clone();
    let id_i3 = added.created_items["i3"].clone();

    uds.counters.reset();
    let r_add = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_add.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_add.discovered_files, 6);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "add-v3-i3",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 3. Delete file i3 -> Incremental!
    direct_lib
        .apply(
            "del-i3".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(id_i3.clone()),
            }],
        )
        .await
        .unwrap();
    uds.counters.reset();
    let r_del = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_del.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_del.discovered_files, 5);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "del-i3",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 4. Soft-delete file v3 (`SetManagedItemHidden { hidden: true }`) -> Incremental!
    let tag_v3 = "00000000-0000-4000-8000-000000000011";
    apply_managed_mutation(
        &owner,
        direct_lib.space(),
        "hide-item-v3",
        vec![ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(id_v3.clone()),
            tag: tag_v3.into(),
            hidden: true,
        }],
    )
    .await;
    uds.counters.reset();
    let r_hide_v3 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_hide_v3.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_hide_v3.discovered_files, 4);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "hide-item-v3",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 5. Restore file v3 (`SetManagedItemHidden { hidden: false }`) -> Incremental (also test direct Library)!
    apply_managed_mutation(
        &owner,
        direct_lib.space(),
        "unhide-item-v3",
        vec![ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(id_v3.clone()),
            tag: tag_v3.into(),
            hidden: false,
        }],
    )
    .await;
    let r_unhide_v3 = run_cycle_boxed(&direct_lib, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_unhide_v3.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_unhide_v3.discovered_files, 5);
    assert_matches_fresh_full_scan(
        "unhide-item-v3",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 6. Soft-delete v2's `trove:representation` edge (`SetManagedEdgeHidden { hidden: true }`) -> Incremental!
    let rep_edge_v2 = find_representation_edge_id(&direct_lib, &id_v2).await;
    let tag_edge_v2 = "00000000-0000-4000-8000-000000000022";
    apply_managed_mutation(
        &owner,
        direct_lib.space(),
        "hide-rep-v2",
        vec![ItemMutation::SetManagedEdgeHidden {
            edge_id: rep_edge_v2.clone(),
            tag: tag_edge_v2.into(),
            hidden: true,
        }],
    )
    .await;
    uds.counters.reset();
    let r_hide_edge = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_hide_edge.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_hide_edge.discovered_files, 4);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "hide-rep-v2",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 7. Restore v2's `trove:representation` edge (`SetManagedEdgeHidden { hidden: false }`) -> Incremental!
    apply_managed_mutation(
        &owner,
        direct_lib.space(),
        "unhide-rep-v2",
        vec![ItemMutation::SetManagedEdgeHidden {
            edge_id: rep_edge_v2.clone(),
            tag: tag_edge_v2.into(),
            hidden: false,
        }],
    )
    .await;
    uds.counters.reset();
    let r_unhide_edge = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_unhide_edge.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_unhide_edge.discovered_files, 5);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "unhide-rep-v2",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 8. Edit v2's representation edge `trove:media_kind`: video -> image -> video -> Incremental!
    direct_lib
        .apply(
            "edit-edge-kind-to-image".into(),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: rep_edge_v2.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: MEDIA_KIND.into(),
                    value: ItemPropertyValue::Json("image".into()),
                }],
            }],
        )
        .await
        .unwrap();
    uds.counters.reset();
    let r_kind_img = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_kind_img.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "edge-video-to-image",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    direct_lib
        .apply(
            "edit-edge-kind-back-to-video".into(),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: rep_edge_v2.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: MEDIA_KIND.into(),
                    value: ItemPropertyValue::Json("video".into()),
                }],
            }],
        )
        .await
        .unwrap();
    uds.counters.reset();
    let r_kind_vid = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_kind_vid.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "edge-image-to-video",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 9. Edit i1's `cas_hash` & `file_size` (`SetFile`) + edit i2's `title` (`Rename`) -> Incremental!
    let rev_before_i1 = state
        .list_discovered_files()
        .unwrap()
        .into_iter()
        .find(|r| r.file_item_id == id_i1)
        .unwrap()
        .sync_revision;
    let rev_before_i2 = state
        .list_discovered_files()
        .unwrap()
        .into_iter()
        .find(|r| r.file_item_id == id_i2)
        .unwrap()
        .sync_revision;

    direct_lib
        .apply(
            "edit-hash-and-title".into(),
            None,
            vec![
                ItemMutation::SetFile {
                    item: ItemRef::Id(id_i1.clone()),
                    file: ItemFile {
                        hash: h_i1_new.clone(),
                        size: s_i1_new,
                        media_type: "image/png".into(),
                    },
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(id_i2.clone()),
                    title: "image_2_renamed.png".into(),
                },
            ],
        )
        .await
        .unwrap();
    uds.counters.reset();
    let r_edit = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_edit.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_eq!(
        r_edit.lane1_files_flushed, 1,
        "changed cas_hash on i1 must re-flush Lane 1"
    );
    let rows_after_edit = state.list_discovered_files().unwrap();
    let row_i1 = rows_after_edit
        .iter()
        .find(|r| r.file_item_id == id_i1)
        .unwrap();
    let row_i2 = rows_after_edit
        .iter()
        .find(|r| r.file_item_id == id_i2)
        .unwrap();
    assert_eq!(row_i1.cas_hash, h_i1_new);
    assert_eq!(row_i1.sync_revision, rev_before_i1 + 1);
    assert_eq!(row_i2.title, "image_2_renamed.png");
    assert_eq!(row_i2.sync_revision, rev_before_i2);
    assert_matches_fresh_full_scan(
        "set-file-and-rename",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 10. Hide parent `trove:artifact` of v1 WITHOUT hiding the edge -> fails closed to Full scan!
    let tag_art_v1 = "00000000-0000-4000-8000-000000000033";
    apply_managed_mutation(
        &owner,
        direct_lib.space(),
        "hide-art-v1",
        vec![ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(art_v1.clone()),
            tag: tag_art_v1.into(),
            hidden: true,
        }],
    )
    .await;
    uds.counters.reset();
    let r_hide_art = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_hide_art.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_hide_art.discovered_files, 4);
    assert!(uds.counters.full_scan_queries.load(Ordering::SeqCst) > 0);
    assert_matches_fresh_full_scan(
        "hide-art-v1",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 11. Restore parent `trove:artifact` of v1 -> recovers INCREMENTALLY via Children lookup!
    apply_managed_mutation(
        &owner,
        direct_lib.space(),
        "unhide-art-v1",
        vec![ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(art_v1.clone()),
            tag: tag_art_v1.into(),
            hidden: false,
        }],
    )
    .await;
    uds.counters.reset();
    let r_unhide_art = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_unhide_art.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_unhide_art.discovered_files, 5);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_matches_fresh_full_scan(
        "unhide-art-v1",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 12. Delete parent `trove:artifact` of v3 WITHOUT touching edge -> fails closed to Full scan!
    direct_lib
        .apply(
            "del-art-v3".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(art_v3.clone()),
            }],
        )
        .await
        .unwrap();
    uds.counters.reset();
    let r_del_art = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_del_art.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_del_art.discovered_files, 4);
    assert_matches_fresh_full_scan(
        "del-art-v3",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;

    // 13. Remove `ARTIFACT_TYPE` from an existing artifact item -> fails closed to Full scan!
    // (Create a standalone artifact first, absorb it incrementally, then strip `ARTIFACT_TYPE`
    // so Weft's relation schema permits `RemoveType` while exercising `removed_membership_types`.)
    let standalone_art = direct_lib
        .apply(
            "create-standalone-art".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "standalone_art".into(),
                kind: ItemContentKind::Metadata,
                types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                title: "standalone-artifact".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["standalone_art"]
        .clone();
    uds.counters.reset();
    let r_standalone = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_standalone.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);

    direct_lib
        .apply(
            "untype-standalone-art".into(),
            None,
            vec![ItemMutation::RemoveType {
                item: ItemRef::Id(standalone_art),
                type_id: ARTIFACT_TYPE.into(),
            }],
        )
        .await
        .unwrap();
    uds.counters.reset();
    let r_untype_art = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
    assert_eq!(r_untype_art.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_untype_art.discovered_files, 4);
    assert_matches_fresh_full_scan(
        "untype-standalone-art",
        &direct_lib,
        &state,
        &mut shadow_full,
        MediaKindFilter::All,
    )
    .await;
    assert!(
        !state
            .list_discovered_files()
            .unwrap()
            .iter()
            .find(|r| r.file_item_id == id_v1)
            .unwrap()
            .cas_hash
            .is_empty()
    );

    uds.shutdown().await;
    drop(direct_lib);
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Test 2: Idle cycle proof (both after Lane 1 writes and at true steady state)
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn idle_cycle_and_lane1_property_only_cycle_perform_zero_scan_candidate_and_drift_queries() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Case A: 2 distinct non-matching PNGs (0 clusters, Lane 1 writes only).
    let (h1, s1) = write_png_cas(tmp.path(), &cas_root, "distinct_1", 1, false);
    let (h2, s2) = write_png_cas(tmp.path(), &cas_root, "distinct_2", 7, false);

    let db_url_a = format!("sqlite:{}", tmp.path().join("idle_a.sqlite").display());
    let owner_a = Owner::open(&db_url_a).await.unwrap();
    let ws_a = "idle-lane1-only";
    let seed_a = Library::local(owner_a.clone(), ws_a);
    seed_a.catalog().initialize().await.unwrap();
    let mut muts = Vec::new();
    push_represented_file(&mut muts, "f1", "d1.png", &h1, s1, "image", "image/png");
    push_represented_file(&mut muts, "f2", "d2.png", &h2, s2, "image", "image/png");
    seed_a
        .apply("seed-idle-a".into(), None, muts)
        .await
        .unwrap();
    drop(seed_a);

    let uds_a =
        InstrumentedUdsServer::start(&tmp.path().join("idle_a.sock"), owner_a.clone(), ws_a, None)
            .await;
    let mut state_a = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);

    let r1 = run_analysis_cycle(&uds_a.library, &mut state_a, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r1.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r1.analyzed_ok, 2);
    assert_eq!(r1.lane1_files_flushed, 2);
    assert_eq!(r1.lane2_clusters_flushed, 0);

    // Cycle 2 runs right after Analyzer's own Lane 1 property writes!
    uds_a.counters.reset();
    let r2 = run_analysis_cycle(&uds_a.library, &mut state_a, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r2.summary_pages, 1);
    assert_eq!(r2.candidate_files, 0);
    assert_eq!(r2.files_changed, 0);
    assert_eq!(r2.discovered_files, 2);
    assert_eq!(r2.analyzed_ok, 0);
    let (state_c, sum_c, full_c, cand_c, cluster_c, schema_c, get_c, qpage_c) =
        uds_a.counters.snapshot();
    assert_eq!(state_c, 1);
    assert_eq!(sum_c, 1);
    assert_eq!(
        full_c, 0,
        "must perform 0 full-scan queries after Lane 1 writes"
    );
    assert_eq!(
        cand_c, 0,
        "must perform 0 candidate queries after Lane 1 writes"
    );
    assert_eq!(
        cluster_c, 0,
        "must perform 0 cluster/drift/hydration queries after Lane 1 writes"
    );
    assert_eq!(
        schema_c, 0,
        "must skip ensure_similarity_schema when definitions unchanged"
    );
    assert_eq!(get_c, 0);
    assert_eq!(qpage_c, 0);

    // Cycle 3 runs at true steady state (`watermark == latest`).
    uds_a.counters.reset();
    let r3 = run_analysis_cycle(&uds_a.library, &mut state_a, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r3.discovery_mode, DiscoveryMode::Idle);
    assert_eq!(r3.summary_pages, 0);
    assert_eq!(r3.candidate_files, 0);
    assert_eq!(r3.files_changed, 0);
    assert_eq!(r3.discovered_files, 2);
    assert_eq!(
        uds_a.counters.snapshot(),
        (1, 0, 0, 0, 0, 0, 0, 0),
        "idle cycle must execute ONLY a single State RPC"
    );

    uds_a.shutdown().await;
    owner_a.close().await.unwrap();

    // Case B: mirrored PNG pair producing an active cluster G00001 -> steady-state idle.
    let (hm1, sm1) = write_png_cas(tmp.path(), &cas_root, "mirror_1", 3, false);
    let (hm2, sm2) = write_png_cas(tmp.path(), &cas_root, "mirror_2", 3, true);

    let db_url_b = format!("sqlite:{}", tmp.path().join("idle_b.sqlite").display());
    let owner_b = Owner::open(&db_url_b).await.unwrap();
    let ws_b = "idle-with-cluster";
    let seed_b = Library::local(owner_b.clone(), ws_b);
    seed_b.catalog().initialize().await.unwrap();
    let mut muts_b = Vec::new();
    push_represented_file(&mut muts_b, "m1", "m1.png", &hm1, sm1, "image", "image/png");
    push_represented_file(&mut muts_b, "m2", "m2.png", &hm2, sm2, "image", "image/png");
    seed_b
        .apply("seed-idle-b".into(), None, muts_b)
        .await
        .unwrap();
    drop(seed_b);

    let uds_b =
        InstrumentedUdsServer::start(&tmp.path().join("idle_b.sock"), owner_b.clone(), ws_b, None)
            .await;
    let mut state_b = StateDb::open_in_memory().unwrap();

    let rb1 = run_analysis_cycle(&uds_b.library, &mut state_b, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(rb1.discovery_mode, DiscoveryMode::Full);
    assert_eq!(rb1.lane2_clusters_flushed, 1);

    // Cycle 2 advances watermark past Cycle 1's own Lane 2 commit with 0 full-scan/candidate queries.
    uds_b.counters.reset();
    let rb2 = run_analysis_cycle(&uds_b.library, &mut state_b, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(rb2.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(uds_b.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds_b.counters.candidate_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds_b.counters.schema_queries.load(Ordering::SeqCst), 0);

    // Cycle 3 is true idle with active cluster G00001 -> ZERO cluster-drift queries!
    uds_b.counters.reset();
    let rb3 = run_analysis_cycle(&uds_b.library, &mut state_b, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(rb3.discovery_mode, DiscoveryMode::Idle);
    assert_eq!(rb3.discovered_files, 2);
    assert_eq!(
        uds_b.counters.snapshot(),
        (1, 0, 0, 0, 0, 0, 0, 0),
        "idle cycle with active clusters must execute ONLY State RPC"
    );

    uds_b.shutdown().await;
    owner_b.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Test 3: Retry-due CAS item still retries on an idle cycle
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn retry_due_cas_item_retries_on_idle_cycle_without_crdt_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h1, s1) = write_png_cas(tmp.path(), &cas_root, "retry_1", 5, false);
    // Build img_2 in a staging root so its CAS object is initially missing from `cas_root`.
    let staging_cas = tmp.path().join("staging_cas");
    std::fs::create_dir_all(&staging_cas).unwrap();
    let (h2, s2) = write_png_cas(tmp.path(), &staging_cas, "retry_2", 5, true);

    let db_url = format!("sqlite:{}", tmp.path().join("retry_idle.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "retry-due-idle";
    let seed_lib = Library::local(owner.clone(), workspace_id);
    seed_lib.catalog().initialize().await.unwrap();
    let mut muts = Vec::new();
    push_represented_file(&mut muts, "r1", "r1.png", &h1, s1, "image", "image/png");
    push_represented_file(&mut muts, "r2", "r2.png", &h2, s2, "image", "image/png");
    seed_lib
        .apply("seed-retry".into(), None, muts)
        .await
        .unwrap();

    let uds = InstrumentedUdsServer::start(
        &tmp.path().join("retry_idle.sock"),
        owner.clone(),
        workspace_id,
        None,
    )
    .await;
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

    // Cycle 1: r1 succeeds, r2 fails with retryable `MissingFile`.
    let r1 = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r1.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r1.analyzed_ok, 1);
    assert_eq!(r1.analyzed_errors, 1);
    assert_eq!(
        state.cas_status(&h2).unwrap().as_deref(),
        Some("retryable_error")
    );

    // Cycle 2 absorbs Cycle 1's Lane 1 write while r2's retry deadline is still in the future.
    let r2 = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r2.analyzed_ok, 0);

    // Restore r2's CAS object and make its `next_retry_at_ms <= now_ms` deterministically
    // (zero wall-clock sleep) while CRDT `change_head` stays completely unchanged!
    let src_blob = staging_cas.join(&h2[0..2]).join(&h2[2..4]).join(&h2);
    let dst_dir = cas_root.join(&h2[0..2]).join(&h2[2..4]);
    std::fs::create_dir_all(&dst_dir).unwrap();
    std::fs::copy(&src_blob, dst_dir.join(&h2)).unwrap();

    let past_ms = current_epoch_ms().saturating_sub(300_000);
    state
        .record_cas_error(
            &h2,
            MediaKind::Image,
            "transient missing object",
            true,
            past_ms,
        )
        .unwrap();
    let (status, _, next_retry_at_ms) = state.cas_retry_info(&h2).unwrap().unwrap();
    assert_eq!(status, "retryable_error");
    assert!(next_retry_at_ms <= current_epoch_ms());

    let head_before = seed_lib.state().await.unwrap().change_head;
    assert_eq!(
        state.discovery_watermark().unwrap().unwrap().change_head,
        head_before
    );

    // Cycle 3: CRDT is IDLE (`watermark == latest`), yet r2 MUST retry, succeed,
    // form cluster G00001 with r1, and flush Lane 1 + Lane 2 with 0 full-scan queries!
    uds.counters.reset();
    let r3 = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r3.discovery_mode, DiscoveryMode::Idle);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds.counters.candidate_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds.counters.schema_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r3.analyzed_ok, 1);
    assert_eq!(r3.analyzed_errors, 0);
    assert_eq!(r3.lane1_files_flushed, 1);
    assert_eq!(r3.lane2_clusters_flushed, 1);
    assert_eq!(state.cas_status(&h2).unwrap().as_deref(), Some("ok"));
    assert_eq!(state.active_cluster_map().unwrap().len(), 1);

    uds.shutdown().await;
    drop(seed_lib);
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Test 4: External CRDT cluster drift & ignore marker without file changes
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn external_crdt_cluster_drift_and_ignore_marker_trigger_reconcile_without_file_changes() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h1, s1) = write_png_cas(tmp.path(), &cas_root, "drift_1", 3, false);
    let (h2, s2) = write_png_cas(tmp.path(), &cas_root, "drift_2", 3, true);

    let db_url = format!("sqlite:{}", tmp.path().join("drift_inc.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "external-drift-ignore";
    let direct_lib = Library::local(owner.clone(), workspace_id);
    direct_lib.catalog().initialize().await.unwrap();
    let mut muts = Vec::new();
    push_represented_file(&mut muts, "d1", "d1.png", &h1, s1, "image", "image/png");
    push_represented_file(&mut muts, "d2", "d2.png", &h2, s2, "image", "image/png");
    direct_lib
        .apply("seed-drift".into(), None, muts)
        .await
        .unwrap();

    let uds = InstrumentedUdsServer::start(
        &tmp.path().join("drift_inc.sock"),
        owner.clone(),
        workspace_id,
        None,
    )
    .await;
    let mut state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);

    // Cycle 1 creates cluster G00001; Cycle 2 settles watermark.
    let r1 = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r1.lane2_clusters_flushed, 1);
    let _ = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();

    let cluster = state.list_active_clusters().unwrap().pop().unwrap();
    let cluster_id = cluster.crdt_item_id.clone().unwrap();

    // 4a. External property-only drift on cluster item (NO file changes!).
    direct_lib
        .apply(
            "corrupt-savings-band".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(cluster_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_SAVINGS_BAND.into(),
                    value: ItemPropertyValue::Json(SIM_SAVINGS_2GB_PLUS.into()),
                }],
            }],
        )
        .await
        .unwrap();

    uds.counters.reset();
    let r_prop = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_prop.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_prop.candidate_files, 0);
    assert_eq!(r_prop.files_changed, 0);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds.counters.candidate_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds.counters.schema_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r_prop.phase0_clusters_flushed, 1);
    assert_eq!(
        direct_lib.get(cluster_id.clone()).await.unwrap().properties[SIM_SAVINGS_BAND].as_str(),
        Some(SIM_SAVINGS_UNDER_50MB)
    );

    // Settle watermark past Analyzer's repair commit.
    let _ = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();

    // 4b. External member edge unlink (NO file changes!).
    let edges = direct_lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: cluster_id.clone(),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                },
                predicate: ItemFilter::default().into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    let member_edge_id = edges
        .entries
        .iter()
        .find_map(|e| {
            e.edge
                .as_ref()
                .filter(|edge| {
                    edge.alive
                        && edge
                            .properties
                            .get(SOURCE_PROPERTY)
                            .and_then(|v| v.as_str())
                            == Some(SIMILARITY_SOURCE)
                })
                .map(|edge| edge.id.clone())
        })
        .unwrap();
    direct_lib
        .apply(
            "unlink-cluster-member".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: member_edge_id,
            }],
        )
        .await
        .unwrap();

    uds.counters.reset();
    let r_unlink = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_unlink.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_unlink.candidate_files, 0);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds.counters.candidate_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r_unlink.phase0_clusters_flushed, 1);

    let repaired_edges = direct_lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: cluster_id.clone(),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                },
                predicate: ItemFilter::default().into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(repaired_edges.entries.len(), 2);

    // Settle watermark again.
    let _ = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();

    // 4c. External `trove:similarity_ignore` marker creation (NO file changes!).
    let ignore_sig = sim_ignore_signature(cluster.tier.as_str(), [h1.as_str(), h2.as_str()]);
    let ext_key = ExternalId {
        namespace: SIMILARITY_IGNORE_NAMESPACE.into(),
        value: ignore_sig.clone(),
    }
    .key()
    .unwrap();
    let mut ignore_props = ItemProperties::new();
    ignore_props.insert(EXTERNAL_ID_PROPERTY.into(), ext_key.into());
    ignore_props.insert(SIM_IGNORE_SIGNATURE.into(), ignore_sig.clone().into());
    ignore_props.insert(SIM_TIER.into(), cluster.tier.as_str().into());
    ignore_props.insert(SIM_IGNORED_AT_MS.into(), 1_700_000_000_000i64.into());
    direct_lib
        .apply(
            "create-ignore-inc".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "ign".into(),
                kind: ItemContentKind::Metadata,
                types: vec![CATALOG_TYPE.into(), SIMILARITY_IGNORE_TYPE.into()],
                title: ignore_sig,
                properties: ignore_props,
                file: None,
            }],
        )
        .await
        .unwrap();

    uds.counters.reset();
    let r_ignore = run_analysis_cycle(&uds.library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_ignore.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_ignore.candidate_files, 0);
    assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
    assert_eq!(uds.counters.candidate_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r_ignore.phase0_clusters_flushed, 1);
    assert!(state.active_cluster_map().unwrap().is_empty());
    assert!(!direct_lib.get(cluster_id).await.unwrap().summary.alive);

    uds.shutdown().await;
    drop(direct_lib);
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Test 5: Watermark invalidation, dry_run immutability, & mid-full-scan shutdown
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn watermark_invalidation_dry_run_immutability_and_mid_scan_shutdown() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h_vid, s_vid) = write_cas_bytes(&cas_root, b"invalidation-video-bytes");
    let (h_img, s_img) = write_cas_bytes(&cas_root, b"invalidation-image-bytes");

    let db_url = format!("sqlite:{}", tmp.path().join("inval.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "watermark-invalidation";
    let direct_lib = Library::local(owner.clone(), workspace_id);
    direct_lib.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&direct_lib).await.unwrap();

    let mut seed = Vec::new();
    push_represented_file(
        &mut seed,
        "v1",
        "vid.mp4",
        &h_vid,
        s_vid,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed,
        "i1",
        "img.png",
        &h_img,
        s_img,
        "image",
        "image/png",
    );
    direct_lib
        .apply("seed-inval".into(), None, seed)
        .await
        .unwrap();

    let uds = InstrumentedUdsServer::start(
        &tmp.path().join("inval.sock"),
        owner.clone(),
        workspace_id,
        None,
    )
    .await;

    let mut state = StateDb::open_in_memory().unwrap();
    state
        .record_cas_success(&h_vid, &synthetic_analyzed(MediaKind::Video, 11))
        .unwrap();
    state
        .record_cas_success(&h_img, &synthetic_analyzed(MediaKind::Image, 12))
        .unwrap();
    let (_tx, mut rx) = watch::channel(false);

    // 5a. `dry_run == true` must NEVER create or mutate watermark / schema_verified flags.
    let dry_cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::Video,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: true,
    };
    let r_dry = run_analysis_cycle(&uds.library, &mut state, &dry_cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_dry.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_dry.discovered_files, 1);
    assert!(state.discovery_watermark().unwrap().is_none());
    assert!(state.similarity_schema_verified().unwrap().is_none());

    // 5b. Real run with `MediaKindFilter::Video` persists watermark + schema_verified.
    let video_cfg = AnalyzerConfig {
        dry_run: false,
        ..dry_cfg.clone()
    };
    let r_vid = run_analysis_cycle(&uds.library, &mut state, &video_cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_vid.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_vid.discovered_files, 1);
    let wm_video = state.discovery_watermark().unwrap().unwrap();
    assert_eq!(wm_video.media_kind_filter, "video");
    let sv_video = state.similarity_schema_verified().unwrap().unwrap();
    assert_eq!(sv_video.workspace_id, workspace_id);

    // Dry run AFTER watermark exists must STILL never mutate persisted watermark or schema flag!
    let r_dry2 = run_analysis_cycle(&uds.library, &mut state, &dry_cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_dry2.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(state.discovery_watermark().unwrap(), Some(wm_video.clone()));
    assert_eq!(
        state.similarity_schema_verified().unwrap(),
        Some(sv_video.clone())
    );

    // 5c. Switching `media_kind_filter` (`Video` -> `All`) invalidates watermark -> Full scan!
    let all_cfg = AnalyzerConfig {
        media_kind_filter: MediaKindFilter::All,
        ..video_cfg.clone()
    };
    uds.counters.reset();
    let r_all = run_analysis_cycle(&uds.library, &mut state, &all_cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_all.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_all.discovered_files, 2);
    assert!(uds.counters.full_scan_queries.load(Ordering::SeqCst) > 0);
    assert_eq!(
        state
            .discovery_watermark()
            .unwrap()
            .unwrap()
            .media_kind_filter,
        "all"
    );

    // Settle watermark to Idle.
    let _ = run_analysis_cycle(&uds.library, &mut state, &all_cfg, &mut rx)
        .await
        .unwrap();
    let wm_settled = state.discovery_watermark().unwrap().unwrap();
    assert_eq!(
        wm_settled.change_head,
        direct_lib.state().await.unwrap().change_head
    );

    // 5d. `definitions_changed == true` invalidates watermark & forces `ensure_similarity_schema`!
    let mut custom_schema = SchemaSet::new("test:custom-def-invalidation:v1");
    custom_schema.item_type("trove:test_custom_def_marker");
    direct_lib
        .apply(
            "install-custom-def".into(),
            None,
            custom_schema.mutations().unwrap(),
        )
        .await
        .unwrap();

    uds.counters.reset();
    let r_defs = run_analysis_cycle(&uds.library, &mut state, &all_cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_defs.discovery_mode, DiscoveryMode::Full);
    assert!(uds.counters.full_scan_queries.load(Ordering::SeqCst) > 0);
    assert!(
        uds.counters.schema_queries.load(Ordering::SeqCst) > 0,
        "definitions_changed must re-verify similarity schema"
    );

    // 5e. Epoch mismatch invalidates watermark & schema marker -> Full scan!
    let stale_wm = DiscoveryWatermark {
        workspace_id: workspace_id.into(),
        epoch: "stale-epoch-mismatch".into(),
        change_head: 1,
        media_kind_filter: "all".into(),
    };
    state.set_discovery_watermark(&stale_wm).unwrap();
    state
        .set_similarity_schema_verified(&SchemaVerifiedMarker {
            workspace_id: workspace_id.into(),
            epoch: "stale-epoch-mismatch".into(),
        })
        .unwrap();

    uds.counters.reset();
    let r_epoch = run_analysis_cycle(&uds.library, &mut state, &all_cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r_epoch.discovery_mode, DiscoveryMode::Full);
    assert!(uds.counters.full_scan_queries.load(Ordering::SeqCst) > 0);
    assert!(uds.counters.schema_queries.load(Ordering::SeqCst) > 0);
    let real_epoch = direct_lib.state().await.unwrap().epoch;
    assert_eq!(
        state.discovery_watermark().unwrap().unwrap().epoch,
        real_epoch
    );
    assert_eq!(
        state.similarity_schema_verified().unwrap().unwrap().epoch,
        real_epoch
    );

    uds.shutdown().await;

    // 5f. Shutdown mid-full-scan (between page 1 and page 2) MUST NOT advance watermark!
    // Seed 130 videos so full scan spans 2 pages (> 128).
    let (h_bulk, s_bulk) = write_cas_bytes(&cas_root, b"bulk-video-for-2-page-scan");
    let mut bulk = Vec::new();
    for i in 0..130 {
        push_represented_file(
            &mut bulk,
            &format!("bulk_{i}"),
            &format!("bulk_{i}.mp4"),
            &h_bulk,
            s_bulk,
            "video",
            "video/mp4",
        );
    }
    direct_lib
        .apply("seed-bulk-130".into(), None, bulk)
        .await
        .unwrap();

    // Force a full scan via stale watermark, then deterministically cancel on page 2.
    let prior_wm = DiscoveryWatermark {
        workspace_id: workspace_id.into(),
        epoch: "force-full-scan-before-shutdown".into(),
        change_head: 1,
        media_kind_filter: "video".into(),
    };
    state.set_discovery_watermark(&prior_wm).unwrap();
    let count_before = state.count_alive_discovered_files(None).unwrap();

    let unblock_page2 = Arc::new(Notify::new());
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let uds_cancel = InstrumentedUdsServer::start(
        &tmp.path().join("inval_cancel.sock"),
        owner.clone(),
        workspace_id,
        Some((Arc::clone(&unblock_page2), cancel_tx)),
    )
    .await;

    let res = run_analysis_cycle(&uds_cancel.library, &mut state, &video_cfg, &mut cancel_rx).await;
    assert!(matches!(res, Err(SyncError::Cancelled)));
    assert_eq!(
        state.discovery_watermark().unwrap(),
        Some(prior_wm),
        "shutdown mid-full-scan must NEVER advance the persisted discovery watermark"
    );
    assert_eq!(
        state.count_alive_discovered_files(None).unwrap(),
        count_before,
        "shutdown mid-full-scan must preserve prior discovered_files cleanly"
    );

    unblock_page2.notify_waiters();
    uds_cancel.shutdown().await;
    drop(direct_lib);
    owner.close().await.unwrap();
}

fn snapshot_by_id(state: &StateDb) -> BTreeMap<String, DiscoveredFileRow> {
    state
        .list_discovered_files()
        .unwrap()
        .into_iter()
        .map(|row| (row.file_item_id.clone(), row))
        .collect()
}

// ---------------------------------------------------------------------------
// Test 6 (P1-4): dry_run mutating discovered_files invalidates watermark
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn dry_run_overwriting_dual_represented_file_invalidates_watermark_so_real_all_run_restores_video()
 {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h_dual, s_dual) = write_cas_bytes(&cas_root, b"dual-represented-media-bytes");
    let (h_extra, s_extra) = write_cas_bytes(&cas_root, b"extra-incremental-dry-run-image");

    let db_url = format!("sqlite:{}", tmp.path().join("p1_4.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "dry-run-dual-rep-watermark";
    let direct_lib = Library::local(owner.clone(), workspace_id);
    direct_lib.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&direct_lib).await.unwrap();

    // Seed ONE `trove:file` linked from TWO `trove:artifact` parents: one `video` edge and one
    // `image` edge. Under `MediaKindFilter::All`, `Video` is scanned before `Image` so the file
    // is classified as `MediaKind::Video`.
    let applied = direct_lib
        .apply(
            "seed-dual-represented".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "art_vid".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "artifact:video".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art_img".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "artifact:image".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_dual".into(),
                    kind: ItemContentKind::File,
                    types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                    title: "dual.mp4".into(),
                    properties: [(MEDIA_KIND.into(), "video".into())].into(),
                    file: Some(ItemFile {
                        hash: h_dual.clone(),
                        size: s_dual,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "rep_vid".into(),
                    parent: ItemRef::Temp("art_vid".into()),
                    child: ItemRef::Temp("f_dual".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_KIND.into(), "video".into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep_img".into(),
                    parent: ItemRef::Temp("art_img".into()),
                    child: ItemRef::Temp("f_dual".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_KIND.into(), "image".into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let dual_file_id = applied.created_items["f_dual"].clone();

    let uds = InstrumentedUdsServer::start(
        &tmp.path().join("p1_4.sock"),
        owner.clone(),
        workspace_id,
        None,
    )
    .await;

    let mut state = StateDb::open_in_memory().unwrap();
    state
        .record_cas_success(&h_dual, &synthetic_analyzed(MediaKind::Video, 31))
        .unwrap();
    state
        .record_cas_success(&h_extra, &synthetic_analyzed(MediaKind::Image, 32))
        .unwrap();
    let (_tx, mut rx) = watch::channel(false);

    let real_all_cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::All,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };

    // 1. Real `All` scan classifies the dual-represented file as `Video` and settles to `Idle`.
    let r1 = run_cycle_boxed(&uds.library, &mut state, &real_all_cfg, &mut rx).await;
    assert_eq!(r1.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r1.discovered_files, 1);

    // Advance watermark past our own Lane 1 flush, then verify Idle at unchanged head.
    let r2 = run_cycle_boxed(&uds.library, &mut state, &real_all_cfg, &mut rx).await;
    assert_eq!(r2.discovery_mode, DiscoveryMode::Incremental);
    let r3 = run_cycle_boxed(&uds.library, &mut state, &real_all_cfg, &mut rx).await;
    assert_eq!(r3.discovery_mode, DiscoveryMode::Idle);

    let head_before_dry = direct_lib.state().await.unwrap().change_head;
    let wm_before_dry = state.discovery_watermark().unwrap().unwrap();
    assert_eq!(wm_before_dry.media_kind_filter, "all");
    assert_eq!(wm_before_dry.change_head, head_before_dry);
    let sv_before_dry = state.similarity_schema_verified().unwrap().unwrap();

    let snap_before = snapshot_by_id(&state);
    assert_eq!(snap_before[&dual_file_id].media_kind, MediaKind::Video);
    assert!(snap_before[&dual_file_id].alive);

    // 2. Run `Image`-only `dry_run` with UNCHANGED CRDT head. It overwrites `f_dual`'s SQLite row
    // to `MediaKind::Image`, and MUST atomically invalidate the persisted discovery watermark.
    let dry_img_cfg = AnalyzerConfig {
        media_kind_filter: MediaKindFilter::Image,
        dry_run: true,
        ..real_all_cfg.clone()
    };
    let r_dry_img = run_cycle_boxed(&uds.library, &mut state, &dry_img_cfg, &mut rx).await;
    assert_eq!(r_dry_img.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_dry_img.discovered_files, 1);
    assert_eq!(
        snapshot_by_id(&state)[&dual_file_id].media_kind,
        MediaKind::Image
    );
    assert!(
        state.discovery_watermark().unwrap().is_none(),
        "dry_run mutating discovered_files must invalidate the persisted discovery watermark"
    );
    assert_eq!(
        state.similarity_schema_verified().unwrap(),
        Some(sv_before_dry),
        "dry_run must not mutate the persisted similarity schema verification marker"
    );
    assert_eq!(
        direct_lib.state().await.unwrap().change_head,
        head_before_dry,
        "dry_run must not mutate CRDT state"
    );

    // 3. Return to real `All` run with STILL-UNCHANGED CRDT head. MUST NOT take `Idle`, MUST run
    // a full scan, and MUST restore `f_dual` to `MediaKind::Video`!
    uds.counters.reset();
    let r_restore = run_cycle_boxed(&uds.library, &mut state, &real_all_cfg, &mut rx).await;
    assert_eq!(
        r_restore.discovery_mode,
        DiscoveryMode::Full,
        "real All run after dry_run mutation must NOT take Idle with corrupted classifications"
    );
    assert!(uds.counters.full_scan_queries.load(Ordering::SeqCst) > 0);
    assert_eq!(
        snapshot_by_id(&state)[&dual_file_id].media_kind,
        MediaKind::Video,
        "real All run must restore Video precedence for dual-represented file"
    );
    let wm_restored = state.discovery_watermark().unwrap().unwrap();
    assert_eq!(wm_restored.media_kind_filter, "all");
    assert_eq!(wm_restored.change_head, head_before_dry);

    // 4. Same-filter incremental `dry_run` that mutates `discovered_files` (new image file) must
    // also invalidate the watermark so the next real `All` run cannot skip cluster reconciliation.
    let mut add_extra = Vec::new();
    push_represented_file(
        &mut add_extra,
        "f_extra",
        "extra.png",
        &h_extra,
        s_extra,
        "image",
        "image/png",
    );
    let extra_res = direct_lib
        .apply("add-extra-for-dry-inc".into(), None, add_extra)
        .await
        .unwrap();
    let extra_id = extra_res.created_items["f_extra"].clone();

    let dry_all_cfg = AnalyzerConfig {
        dry_run: true,
        ..real_all_cfg.clone()
    };
    let r_dry_inc = run_cycle_boxed(&uds.library, &mut state, &dry_all_cfg, &mut rx).await;
    assert_eq!(r_dry_inc.discovery_mode, DiscoveryMode::Incremental);
    assert_eq!(r_dry_inc.files_changed, 1);
    assert!(snapshot_by_id(&state).contains_key(&extra_id));
    assert!(
        state.discovery_watermark().unwrap().is_none(),
        "incremental dry_run that mutates discovered_files must invalidate discovery watermark"
    );

    let r_after_dry_inc = run_cycle_boxed(&uds.library, &mut state, &real_all_cfg, &mut rx).await;
    assert_eq!(r_after_dry_inc.discovery_mode, DiscoveryMode::Full);
    assert_eq!(r_after_dry_inc.discovered_files, 2);
    assert_eq!(
        snapshot_by_id(&state)[&dual_file_id].media_kind,
        MediaKind::Video
    );
    assert_eq!(
        snapshot_by_id(&state)[&extra_id].media_kind,
        MediaKind::Image
    );

    uds.shutdown().await;
    drop(direct_lib);
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Test 7 (P1-5): full-scan watermark captures version BEFORE schema & hydration
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[tokio::test]
async fn full_scan_watermark_captures_version_before_schema_and_hydration_so_racing_commits_are_replayed()
 {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let (h1, s1) = write_cas_bytes(&cas_root, b"racing-p1-5-image-a");
    let (h2, s2) = write_cas_bytes(&cas_root, b"racing-p1-5-image-b");

    // --- Subtest A: External CRDT cluster committed AFTER hydration and BEFORE discovery ---
    {
        let db_url = format!(
            "sqlite:{}",
            tmp.path().join("p1_5_cluster.sqlite").display()
        );
        let owner = Owner::open(&db_url).await.unwrap();
        let workspace_id = "p1-5-racing-cluster";
        let direct_lib = Library::local(owner.clone(), workspace_id);
        direct_lib.catalog().initialize().await.unwrap();
        ensure_similarity_schema(&direct_lib).await.unwrap();

        let mut seed = Vec::new();
        push_represented_file(&mut seed, "a", "a.png", &h1, s1, "image", "image/png");
        push_represented_file(&mut seed, "b", "b.png", &h2, s2, "image", "image/png");
        direct_lib
            .apply("seed-p1-5-cluster".into(), None, seed)
            .await
            .unwrap();

        let head_before_cycle1 = direct_lib.state().await.unwrap().change_head;
        let racing_cluster_id: Arc<tokio::sync::Mutex<Option<String>>> =
            Arc::new(tokio::sync::Mutex::new(None));
        let head_after_race = Arc::new(AtomicUsize::new(0));

        let hook_owner = owner.clone();
        let hook_cluster_id = Arc::clone(&racing_cluster_id);
        let hook_head = Arc::clone(&head_after_race);
        let hook: AsyncHook = Arc::new(move || {
            let hook_lib = Library::local(hook_owner.clone(), workspace_id);
            let hook_cluster_id = Arc::clone(&hook_cluster_id);
            let hook_head = Arc::clone(&hook_head);
            Box::pin(async move {
                // Commit an orphan external `G00001` similarity cluster right after Cycle 1's
                // `hydrate_existing_clusters_from_crdt` query returns 0 clusters, strictly BEFORE
                // `discover_files_with_shutdown` starts!
                let ext_key = ExternalId {
                    namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                    value: "G00001".into(),
                }
                .key()
                .unwrap();
                let mut props = ItemProperties::new();
                props.insert(EXTERNAL_ID_PROPERTY.into(), ext_key.into());
                props.insert(SIM_TIER.into(), "01-exact".into());
                props.insert(SIM_MEDIA_KIND.into(), "image".into());
                props.insert(SIM_CLUSTER_KEY.into(), "G00001".into());
                props.insert(SIM_CLUSTER_NUM.into(), 1i64.into());
                props.insert(SIM_MEMBER_COUNT.into(), 2i64.into());
                props.insert(SIM_RECLAIMABLE_BYTES.into(), 1024i64.into());
                props.insert(SIM_SAVINGS_BAND.into(), SIM_SAVINGS_UNDER_50MB.into());
                props.insert(SIM_ALGO_VERSION.into(), ALGO_VERSION.into());
                let res = hook_lib
                    .apply(
                        "racing-external-cluster-create".into(),
                        None,
                        vec![ItemMutation::Create {
                            temp_id: "c1".into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![CATALOG_TYPE.into(), SIMILARITY_CLUSTER_TYPE.into()],
                            title: "G00001".into(),
                            properties: props,
                            file: None,
                        }],
                    )
                    .await
                    .unwrap();
                *hook_cluster_id.lock().await = Some(res.created_items["c1"].clone());
                let head = hook_lib.state().await.unwrap().change_head;
                hook_head.store(head as usize, Ordering::SeqCst);
            })
        });

        let uds = InstrumentedUdsServer::start_with_hook(
            &tmp.path().join("p1_5_cluster.sock"),
            owner.clone(),
            workspace_id,
            None,
            Some(hook),
        )
        .await;

        let mut state = StateDb::open_in_memory().unwrap();
        state
            .record_cas_success(&h1, &synthetic_analyzed(MediaKind::Image, 41))
            .unwrap();
        state
            .record_cas_success(&h2, &synthetic_analyzed(MediaKind::Image, 97))
            .unwrap();
        let (_tx, mut rx) = watch::channel(false);
        let cfg = AnalyzerConfig {
            cas_root: cas_root.clone(),
            media_kind_filter: MediaKindFilter::All,
            workers: 1,
            batch_interval_ms: 0,
            cluster_every: 10,
            extract: ExtractConfig::default(),
            dry_run: false,
        };

        let r1 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(r1.discovery_mode, DiscoveryMode::Full);
        assert_eq!(
            r1.hydrated_clusters, 0,
            "hydration ran before the racing cluster commit"
        );
        let cid = racing_cluster_id
            .lock()
            .await
            .clone()
            .expect("racing cluster hook must have executed");
        let raced_head = head_after_race.load(Ordering::SeqCst) as u64;
        assert!(raced_head > head_before_cycle1);
        assert!(
            direct_lib.get(cid.clone()).await.unwrap().summary.alive,
            "orphan racing cluster was not yet hydrated during Cycle 1"
        );

        let wm1 = state.discovery_watermark().unwrap().unwrap();
        assert_eq!(
            wm1.change_head, head_before_cycle1,
            "full-scan watermark MUST record the pre-schema/pre-hydration version, NOT the post-hydration version"
        );
        assert!(wm1.change_head < raced_head);

        // Cycle 2 MUST observe the racing external cluster via ChangeSummaryPage instead of Idle!
        uds.counters.reset();
        let r2 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(
            r2.discovery_mode,
            DiscoveryMode::Incremental,
            "Cycle 2 must replay the racing cluster commit rather than taking Idle"
        );
        assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
        assert_eq!(
            r2.hydrated_clusters, 1,
            "Cycle 2 must hydrate the racing external cluster G00001"
        );
        assert_eq!(
            r2.phase0_clusters_flushed, 1,
            "Cycle 2 must reconcile and dissolve orphan racing cluster G00001"
        );
        assert!(
            !direct_lib.get(cid).await.unwrap().summary.alive,
            "orphan racing cluster must be dissolved in CRDT on Cycle 2"
        );

        // Cycle 3 (after settling our own dissolve commit) reaches Idle cleanly.
        let r3 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(r3.discovery_mode, DiscoveryMode::Incremental);
        uds.counters.reset();
        let r4 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(r4.discovery_mode, DiscoveryMode::Idle);
        assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);
        assert_eq!(
            uds.counters
                .cluster_or_ignore_queries
                .load(Ordering::SeqCst),
            0
        );

        uds.shutdown().await;
        drop(direct_lib);
        owner.close().await.unwrap();
    }

    // --- Subtest B & C: Schema definition edit racing AFTER schema check & BEFORE discovery ---
    // Tests both pre-installed schema (`installed == false`) and fresh install (`installed == true`).
    for preinstall_schema in [true, false] {
        let label = if preinstall_schema {
            "preinstalled"
        } else {
            "fresh_install"
        };
        let db_url = format!(
            "sqlite:{}",
            tmp.path()
                .join(format!("p1_5_schema_{label}.sqlite"))
                .display()
        );
        let owner = Owner::open(&db_url).await.unwrap();
        let workspace_id = format!("p1-5-racing-schema-{label}");
        let direct_lib = Library::local(owner.clone(), &workspace_id);
        direct_lib.catalog().initialize().await.unwrap();
        if preinstall_schema {
            ensure_similarity_schema(&direct_lib).await.unwrap();
        }

        let mut seed = Vec::new();
        push_represented_file(&mut seed, "a", "a.png", &h1, s1, "image", "image/png");
        direct_lib
            .apply(format!("seed-p1-5-schema-{label}"), None, seed)
            .await
            .unwrap();

        let (schema_id, type_name) = if preinstall_schema {
            (
                "test:racing-schema-preinstalled:v1",
                "trove:test_racing_schema_preinstalled",
            )
        } else {
            (
                "test:racing-schema-fresh-install:v1",
                "trove:test_racing_schema_fresh_install",
            )
        };
        let head_after_schema_race = Arc::new(AtomicUsize::new(0));
        let hook_owner = owner.clone();
        let hook_ws = workspace_id.clone();
        let hook_head = Arc::clone(&head_after_schema_race);
        let hook_label = label.to_owned();
        let hook: AsyncHook = Arc::new(move || {
            let hook_lib = Library::local(hook_owner.clone(), &hook_ws);
            let hook_head = Arc::clone(&hook_head);
            let hook_label = hook_label.clone();
            Box::pin(async move {
                // Commit a schema definition edit right after `ensure_similarity_schema` +
                // hydration have finished, strictly BEFORE `discover_files_with_shutdown` starts!
                let mut racing_schema = SchemaSet::new(schema_id);
                racing_schema.item_type(type_name);
                hook_lib
                    .apply(
                        format!("racing-schema-commit-{hook_label}"),
                        None,
                        racing_schema.mutations().unwrap(),
                    )
                    .await
                    .unwrap();
                let head = hook_lib.state().await.unwrap().change_head;
                hook_head.store(head as usize, Ordering::SeqCst);
            })
        });

        let uds = InstrumentedUdsServer::start_with_hook(
            &tmp.path().join(format!("p1_5_schema_{label}.sock")),
            owner.clone(),
            &workspace_id,
            None,
            Some(hook),
        )
        .await;

        let mut state = StateDb::open_in_memory().unwrap();
        state
            .record_cas_success(&h1, &synthetic_analyzed(MediaKind::Image, 55))
            .unwrap();
        let (_tx, mut rx) = watch::channel(false);
        let cfg = AnalyzerConfig {
            cas_root: cas_root.clone(),
            media_kind_filter: MediaKindFilter::All,
            workers: 1,
            batch_interval_ms: 0,
            cluster_every: 10,
            extract: ExtractConfig::default(),
            dry_run: false,
        };

        let r1 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(r1.discovery_mode, DiscoveryMode::Full);
        let raced_head = head_after_schema_race.load(Ordering::SeqCst) as u64;
        assert!(
            raced_head > 0,
            "racing schema hook must have executed ({label})"
        );

        let wm1 = state.discovery_watermark().unwrap().unwrap();
        assert!(
            wm1.change_head < raced_head,
            "watermark ({}) must be strictly older than racing schema commit ({raced_head}) [{label}]",
            wm1.change_head
        );

        // Cycle 2 MUST observe `definitions_changed == true` via ChangeSummaryPage, fall back to
        // `DiscoveryMode::Full` (NOT `Idle`), and re-verify similarity schema!
        uds.counters.reset();
        let r2 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(
            r2.discovery_mode,
            DiscoveryMode::Full,
            "Cycle 2 must detect racing schema definition change and fall back to Full [{label}]"
        );
        assert!(
            uds.counters.schema_queries.load(Ordering::SeqCst) > 0,
            "Cycle 2 must re-verify similarity schema after racing schema commit [{label}]"
        );
        assert!(
            state.discovery_watermark().unwrap().unwrap().change_head >= raced_head,
            "Cycle 2 watermark must advance past the racing schema commit [{label}]"
        );

        // Cycle 3 reaches `Idle` with 0 schema queries and 0 full-scan queries.
        uds.counters.reset();
        let r3 = run_cycle_boxed(&uds.library, &mut state, &cfg, &mut rx).await;
        assert_eq!(r3.discovery_mode, DiscoveryMode::Idle);
        assert_eq!(uds.counters.schema_queries.load(Ordering::SeqCst), 0);
        assert_eq!(uds.counters.full_scan_queries.load(Ordering::SeqCst), 0);

        uds.shutdown().await;
        drop(direct_lib);
        owner.close().await.unwrap();
    }
}
