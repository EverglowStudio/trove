//! Acceptance Verification Suite: E02 (1M-item & edge-case Oracle parity, store-side
//! `ViewQueryService` / `ViewQueryClient`, incremental `Library::changes()` projections under
//! post-rating refilter & concurrent imports, G03 `similar` grouping, M02 dry-run subroot
//! validation, unified Work first-member ordering) and E05 (1M-item `--release` scale benchmark
//! with 100-sample P95, >200k-row cache residency, >= 10,000 similar clusters, >= 5,000 clusters
//! in the same savings band, a >= 129-file cluster, persisted `ViewStore` re-randomize seed save
//! + fresh reload, and full post-warmup search P95).
//!
//! All databases live exclusively inside RAII `tempfile::TempDir` and are cleaned up unconditionally.
#![cfg(not(target_arch = "wasm32"))]

use serde_json::{Value, json};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemPredicate,
    ItemProperties, ItemQueryOrder, ItemRef, ItemSortDirection, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION,
        COLLECTION_TYPE, CONFIRMED_PROPERTY, EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE,
        IN_COLLECTION_RELATION, SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION,
        SOURCE_PROPERTY, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_ANALYSIS_VERSION, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE,
            MEDIA_CLARITY_SCORE, MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE,
            PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts, RATING100, SIM_ALGO_VERSION,
            SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
            SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_50MB_200MB, SIM_SAVINGS_200MB_500MB,
            SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_UNDER_50MB, SIM_SORT_ORDINAL, SIM_TIER,
            SIM_TIER_CLIP_OVERLAP, SIM_TIER_EDIT_MATCH, SIM_TIER_EXACT, SIM_TIER_HIGH_SIMILAR,
            SOURCE_PROVIDER, TimeField, VARIANT_KEY,
        },
        projection::WorkMetadataPatch,
        search::{ResolvedSearchHit, SearchKind, SearchRequest, provision_search_index},
    },
    views::{
        AppPredicate, AppViewQuery, CREATED_VIEW, CompiledQuery, DEFAULT_PAGE_SIZE,
        DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS, DatePolicy, DateSourceReduce, DateSourceSelector,
        DateTimeZone, DateUnitSelector, FieldFormat, FieldOp, FieldPredicate, MemberOpen, Node,
        Operation, OrderDirection, OrderKind, QueryRef, QueryRegistry, QuerySpec, ResultUnit,
        ScopedOrder, VIEW_QUERY_PATHS, VIEW_SPEC_VERSION, ViewDefinition, ViewFieldDisplay,
        ViewLayout, ViewMountSpec, ViewPresentation, ViewQueryClient, ViewQueryService, ViewRef,
        ViewSource, ViewSpec,
        engine::{
            AggregatedWork, SimilarMemberRow, ViewAnchor, ViewQueryPage, ViewQueryRequest,
            ViewRowPayload, ViewSectionHeader,
        },
        names::{NameTemplate, NameToken},
        presets,
    },
};
use uuid::Uuid;
use web_time::Instant;
use weft_core::{
    ErrorCode,
    client::Client,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, ItemQueryDepth, ItemQueryScope, ItemRelationDirection,
    },
    port::Endpoint,
    service::Owner,
};
use weft_storage::Store;

#[path = "e02_e05_scale_and_oracle/concurrent_pages.rs"]
mod concurrent_pages;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
const SHANGHAI_OFFSET_MS: i64 = 8 * 3600 * 1000;
const DAY_MS: i64 = 86_400 * 1000;
const ORACLE_RANDOM_VERSION: &str = "trove.random.v1";

fn new_id() -> String {
    Uuid::now_v7().to_string()
}

/// Deterministic UUIDv4-formatted ID derived from a stable label for fast bulk seeding.
fn deterministic_uuid(tag: &str) -> Uuid {
    let hash = blake3::hash(tag.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash.as_bytes()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Compute Unix epoch milliseconds for a civil timestamp in `Asia/Shanghai` (fixed UTC+8 since 1992).
/// Uses Howard Hinnant's proleptic Gregorian `days_from_civil` algorithm.
fn shanghai_ms(year: i64, month: i64, day: i64, hour: i64, min: i64, sec: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let utc_local_ms = ((days * 86_400) + hour * 3600 + min * 60 + sec) * 1000;
    utc_local_ms - SHANGHAI_OFFSET_MS
}

/// Independent civil-day formatter for `Asia/Shanghai` (fixed UTC+8 for modern timestamps).
fn oracle_shanghai_day(utc_ms: i64) -> String {
    let local_ms = utc_ms + SHANGHAI_OFFSET_MS;
    let z = local_ms.div_euclid(DAY_MS) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}")
}

/// Independent BLAKE3 derivation for `trove.random.v1` implementing the spec directly
/// without calling `trove_core::library::views::engine::canonical_random_key_hex`.
fn oracle_random_key_hex(seed: &str, parent_scope: &[&str], child_id: &str) -> String {
    fn feed(h: &mut blake3::Hasher, s: &str) {
        h.update(&(s.len() as u64).to_be_bytes());
        h.update(s.as_bytes());
    }
    let mut hasher = blake3::Hasher::new_derive_key(ORACLE_RANDOM_VERSION);
    feed(&mut hasher, ORACLE_RANDOM_VERSION);
    feed(&mut hasher, seed);
    hasher.update(&(parent_scope.len() as u64).to_be_bytes());
    for parent in parent_scope {
        feed(&mut hasher, parent);
    }
    feed(&mut hasher, child_id);
    hasher.finalize().to_hex().to_string()
}

fn oracle_tier_order(tier: &str) -> i64 {
    match tier {
        SIM_TIER_EXACT => 0,
        SIM_TIER_HIGH_SIMILAR => 1,
        SIM_TIER_CLIP_OVERLAP => 2,
        SIM_TIER_EDIT_MATCH => 3,
        other => panic!("unexpected similarity tier: {other}"),
    }
}

fn oracle_savings_band(reclaimable_bytes: u64) -> (&'static str, i64) {
    if reclaimable_bytes >= 2 * GIB {
        (SIM_SAVINGS_2GB_PLUS, 0)
    } else if reclaimable_bytes >= 500 * MIB {
        (SIM_SAVINGS_500MB_2GB, 1)
    } else if reclaimable_bytes >= 200 * MIB {
        (SIM_SAVINGS_200MB_500MB, 2)
    } else if reclaimable_bytes >= 50 * MIB {
        (SIM_SAVINGS_50MB_200MB, 3)
    } else {
        (SIM_SAVINGS_UNDER_50MB, 4)
    }
}

fn unwrap_work(payload: &ViewRowPayload) -> &AggregatedWork {
    match payload {
        ViewRowPayload::Work(w) => w,
        other => panic!("expected Work row, got {other:?}"),
    }
}

fn unwrap_similar(payload: &ViewRowPayload) -> &SimilarMemberRow {
    match payload {
        ViewRowPayload::SimilarMember(m) => m,
        other => panic!("expected SimilarMember row, got {other:?}"),
    }
}

fn percentile_ms(samples: &[f64], pct: f64) -> f64 {
    assert!(!samples.is_empty(), "percentile requires non-empty samples");
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let rank = ((pct * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    (sorted[rank - 1] * 1000.0).round() / 1000.0
}

fn elapsed_ms(start: Instant) -> f64 {
    (start.elapsed().as_secs_f64() * 1_000.0 * 1000.0).round() / 1000.0
}

async fn open_provisioned_library(dir: &tempfile::TempDir, name: &str) -> (Arc<Owner>, Library) {
    let db_path = dir.path().join(format!("{name}.sqlite"));
    let url = format!("sqlite:{}", db_path.display());
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    provision_search_index(&store).await.unwrap();
    store.close().await.unwrap();

    let owner = Owner::open_existing(&url).await.unwrap();
    let library = Library::local(owner.clone(), name);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    (owner, library)
}

/// Store-side Connect RPC host mounting workspace-scoped `Handler::for_workspace` and
/// `ViewQueryService::for_workspace` so `ViewQueryClient` executes genuine Connect RPCs
/// while sharing one store-side incremental projection & compact index cache.
struct ConnectedViewNode {
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    client: Client,
    service: Arc<ViewQueryService>,
    pumps: Vec<tokio::task::JoinHandle<()>>,
}

impl ConnectedViewNode {
    fn connect(owner: Arc<Owner>, workspace: &str) -> Self {
        let handler = weft_core::rpc::Handler::for_workspace(
            owner.clone(),
            false,
            "trove",
            workspace.to_owned(),
        );
        let service = Arc::new(ViewQueryService::for_workspace(owner, workspace.to_owned()));
        let router = service
            .clone()
            .register_shared(weft_core::rpc::router(handler));

        let (caller, mut requests) = Endpoint::with_service(None, 1402, &VIEW_QUERY_PATHS).unwrap();
        let (server, mut responses) = Endpoint::with_service(
            Some(weft_core::rpc::configured_service(router)),
            1402,
            &VIEW_QUERY_PATHS,
        )
        .unwrap();
        let server_weak = Arc::downgrade(&server);
        let caller_weak = Arc::downgrade(&caller);
        let pumps = vec![
            tokio::spawn(async move {
                while let Some(bytes) = requests.recv().await {
                    let Some(server) = server_weak.upgrade() else {
                        break;
                    };
                    server.receive(bytes).unwrap();
                }
            }),
            tokio::spawn(async move {
                while let Some(bytes) = responses.recv().await {
                    let Some(caller) = caller_weak.upgrade() else {
                        break;
                    };
                    caller.receive(bytes).unwrap();
                }
            }),
        ];
        let client = Client::port(caller.clone());
        Self {
            caller,
            server,
            client,
            service,
            pumps,
        }
    }

    async fn close(self) {
        assert!(self.client.close().await);
        assert!(self.caller.close().await);
        drop(self.caller);
        drop(self.server);
        drop(self.client);
        drop(self.service);
        for pump in self.pumps {
            pump.await.unwrap();
        }
    }
}

/// Paginate forward and backward through store-side `ViewQueryClient` over Connect RPC,
/// verifying 100% Oracle parity on every row and section header.
async fn verify_forward_and_backward_pages_via_client(
    client: &ViewQueryClient,
    spec: &ViewSpec,
    scope: ItemQueryScope,
    page_size: u32,
    expected_row_ids: &[String],
    expected_group_paths: &[Vec<String>],
    label: &str,
) -> Vec<ViewQueryPage> {
    let mut forward_pages = Vec::new();
    let mut cursor: Option<String> = None;
    let mut offset = 0usize;
    let mut seen_ids = BTreeSet::new();

    loop {
        let page = client
            .query_view_page(
                spec,
                ViewQueryRequest {
                    scope: scope.clone(),
                    cursor: cursor.clone(),
                    anchor: None,
                    expected_read_version: None,
                    limit: page_size,
                },
                &[],
            )
            .await
            .unwrap_or_else(|e| {
                panic!("{label}: RPC forward query at offset {offset} failed: {e}")
            });

        assert_eq!(page.total_rows, expected_row_ids.len() as u64);
        let end = (offset + page_size as usize).min(expected_row_ids.len());
        let actual_ids: Vec<String> = page.rows.iter().map(|r| r.row_id.clone()).collect();
        assert_eq!(
            actual_ids,
            &expected_row_ids[offset..end],
            "{label}: RPC forward page rows mismatch at [{offset}..{end}]"
        );
        for id in &actual_ids {
            assert!(
                seen_ids.insert(id.clone()),
                "{label}: duplicate row_id `{id}`"
            );
        }
        assert_sections_match(
            &page.sections,
            expected_group_paths,
            offset,
            end,
            &format!("{label} RPC forward[{offset}..{end}]"),
        );

        let expect_more = end < expected_row_ids.len();
        assert_eq!(page.has_more, expect_more);
        assert_eq!(page.has_previous, offset > 0);
        cursor = page.next_cursor.clone();
        forward_pages.push(page);
        offset = end;
        if !expect_more {
            break;
        }
    }
    assert_eq!(seen_ids.len(), expected_row_ids.len());

    if forward_pages.len() > 1 {
        let mut prev_cursor = forward_pages.last().unwrap().prev_cursor.clone();
        let mut expected_end = expected_row_ids.len() - forward_pages.last().unwrap().rows.len();
        let mut page_idx = forward_pages.len() - 1;
        while let Some(tok) = prev_cursor {
            page_idx -= 1;
            let back_page = client
                .query_view_page(
                    spec,
                    ViewQueryRequest {
                        scope: scope.clone(),
                        cursor: Some(tok),
                        anchor: None,
                        expected_read_version: None,
                        limit: page_size,
                    },
                    &[],
                )
                .await
                .unwrap_or_else(|e| panic!("{label}: RPC backward query failed: {e}"));
            let expected_start = expected_end.saturating_sub(page_size as usize);
            let actual_ids: Vec<String> = back_page.rows.iter().map(|r| r.row_id.clone()).collect();
            assert_eq!(actual_ids, &expected_row_ids[expected_start..expected_end]);
            assert_sections_match(
                &back_page.sections,
                expected_group_paths,
                expected_start,
                expected_end,
                &format!("{label} RPC backward[{expected_start}..{expected_end}]"),
            );
            expected_end = expected_start;
            prev_cursor = back_page.prev_cursor;
        }
        assert_eq!(expected_end, 0);
        assert_eq!(page_idx, 0);
    }

    forward_pages
}

// ============================================================================
// Independent Ground-Truth Oracle Structures
// ============================================================================

#[derive(Clone, Debug)]
struct OracleFileRep {
    file_id: String,
}

#[derive(Clone, Debug)]
struct OracleArtifact {
    artifact_id: String,
    media_kind: String,
    media_role: String,
    latest_import_ms: Option<i64>,
    first_import_ms: Option<i64>,
    reps: Vec<OracleFileRep>,
}

#[derive(Clone, Debug)]
struct OracleWork {
    work_id: String,
    title: String,
    rating100: Option<i64>,
    artifacts: Vec<OracleArtifact>,
    authors: Vec<(String, String)>,     // (item_id, title)
    tags: Vec<(String, String)>,        // (item_id, title)
    collections: Vec<(String, String)>, // (item_id, title)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OracleAggregatedWork {
    work_id: String,
    title: String,
    rating100: Option<i64>,
    latest_import_ms: Option<i64>,
    import_day: Option<String>,
    has_video: bool,
    has_image: bool,
    media_count: u64,
    authors: Vec<String>,
    tags: Vec<String>,
    collection: Option<String>,
}

#[derive(Clone, Debug)]
struct OracleClusterEdge {
    edge_id: String,
    file_id: String,
    file_size: u64,
    orig_rank: i64,
    orig_ordinal: i64,
    clarity_score: i64,
    effective_resolution: i64,
    bitrate_bps: i64,
}

#[derive(Clone, Debug)]
struct OracleCluster {
    cluster_id: String,
    tier: String,
    reclaimable_bytes: u64,
    edges: Vec<OracleClusterEdge>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OracleSimilarRow {
    row_id: String,
    cluster_id: String,
    file_id: String,
    tier: String,
    savings_band: String,
    clarity_rank: i64,
    valid_member_count: u64,
    work_ids: Vec<String>,
}

fn oracle_aggregate_works(
    works: &[OracleWork],
    allowed_scope: Option<&BTreeSet<String>>,
) -> Vec<OracleAggregatedWork> {
    let visible = |id: &str| allowed_scope.is_none_or(|s| s.contains(id));
    let mut out = Vec::new();
    for w in works {
        if !visible(&w.work_id) {
            continue;
        }
        let mut latest_import_ms: Option<i64> = None;
        let mut has_video = false;
        let mut has_image = false;
        let mut media_count = 0u64;
        for art in &w.artifacts {
            if !visible(&art.artifact_id) {
                continue;
            }
            if art.media_role == "cover" {
                continue;
            }
            let has_visible_file = art.reps.iter().any(|rep| visible(&rep.file_id));
            if !has_visible_file {
                continue;
            }
            media_count += 1;
            if let Some(ms) = art.latest_import_ms.or(art.first_import_ms) {
                latest_import_ms = Some(latest_import_ms.map_or(ms, |cur| cur.max(ms)));
            }
            match art.media_kind.as_str() {
                "video" => has_video = true,
                "image" | "image_set" => has_image = true,
                _ => {}
            }
        }
        let import_day = latest_import_ms.map(oracle_shanghai_day);
        let authors: Vec<String> = w
            .authors
            .iter()
            .filter(|(id, _)| visible(id))
            .map(|(_, t)| t.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let tags: Vec<String> = w
            .tags
            .iter()
            .filter(|(id, _)| visible(id))
            .map(|(_, t)| t.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let collection = w
            .collections
            .iter()
            .filter(|(id, _)| visible(id))
            .map(|(_, t)| t.clone())
            .min();

        out.push(OracleAggregatedWork {
            work_id: w.work_id.clone(),
            title: w.title.clone(),
            rating100: w.rating100,
            latest_import_ms,
            import_day,
            has_video,
            has_image,
            media_count,
            authors,
            tags,
            collection,
        });
    }
    out
}

fn oracle_sort_recent_imports(rows: &mut [OracleAggregatedWork]) {
    rows.sort_by(|a, b| {
        // Group: import_day DESC, Missing (`unknown-date`) strictly last!
        let day_cmp = match (&a.import_day, &b.import_day) {
            (Some(da), Some(db)) => db.cmp(da),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        let ts_cmp = match (a.latest_import_ms, b.latest_import_ms) {
            (Some(ta), Some(tb)) => tb.cmp(&ta),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        day_cmp.then(ts_cmp).then_with(|| a.work_id.cmp(&b.work_id))
    });
}

fn oracle_sort_rated_default(rows: &mut [OracleAggregatedWork]) {
    rows.sort_by(|a, b| {
        a.title
            .cmp(&b.title)
            .then_with(|| a.work_id.cmp(&b.work_id))
    });
}

fn oracle_sort_rated_multikey(rows: &mut [OracleAggregatedWork]) {
    // rating100 DESC -> latestImport DESC (None last) -> title ASC -> work_id ASC
    rows.sort_by(|a, b| {
        let r_cmp = match (a.rating100, b.rating100) {
            (Some(ra), Some(rb)) => rb.cmp(&ra),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        let t_cmp = match (a.latest_import_ms, b.latest_import_ms) {
            (Some(ta), Some(tb)) => tb.cmp(&ta),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        r_cmp
            .then(t_cmp)
            .then_with(|| a.title.cmp(&b.title))
            .then_with(|| a.work_id.cmp(&b.work_id))
    });
}

fn oracle_compute_similar(
    clusters: &[OracleCluster],
    works: &[OracleWork],
    seed: &str,
    allowed_scope: Option<&BTreeSet<String>>,
) -> Vec<OracleSimilarRow> {
    let visible = |id: &str| allowed_scope.is_none_or(|s| s.contains(id));

    // Build visible File -> sorted distinct Work IDs map.
    let mut visible_works_by_file: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for w in works {
        if !visible(&w.work_id) {
            continue;
        }
        for art in &w.artifacts {
            if !visible(&art.artifact_id) {
                continue;
            }
            for rep in &art.reps {
                if visible(&rep.file_id) {
                    visible_works_by_file
                        .entry(rep.file_id.clone())
                        .or_default()
                        .insert(w.work_id.clone());
                }
            }
        }
    }

    struct ReadyCluster {
        cluster_id: String,
        tier: String,
        tier_order: i64,
        savings_band: String,
        savings_band_order: i64,
        random_hex: String,
        members: Vec<(OracleClusterEdge, Vec<String>)>,
    }

    let mut ready = Vec::new();
    for c in clusters {
        if !visible(&c.cluster_id) {
            continue;
        }
        // Deduplicate by file_id keeping lowest (orig_rank, orig_ordinal, edge_id).
        let mut deduped: BTreeMap<String, OracleClusterEdge> = BTreeMap::new();
        for e in &c.edges {
            if e.file_size == 0 || !visible(&e.file_id) {
                continue;
            }
            if !visible_works_by_file.contains_key(&e.file_id) {
                continue;
            }
            deduped
                .entry(e.file_id.clone())
                .and_modify(|existing| {
                    if (e.orig_rank, e.orig_ordinal, e.edge_id.as_str())
                        < (
                            existing.orig_rank,
                            existing.orig_ordinal,
                            existing.edge_id.as_str(),
                        )
                    {
                        *existing = e.clone();
                    }
                })
                .or_insert_with(|| e.clone());
        }
        if deduped.len() < 2 {
            continue;
        }
        let mut members: Vec<(OracleClusterEdge, Vec<String>)> = deduped
            .into_values()
            .map(|e| {
                let wids: Vec<String> = visible_works_by_file[&e.file_id].iter().cloned().collect();
                (e, wids)
            })
            .collect();
        members.sort_by(|(a, _), (b, _)| {
            b.clarity_score
                .cmp(&a.clarity_score)
                .then_with(|| b.effective_resolution.cmp(&a.effective_resolution))
                .then_with(|| b.bitrate_bps.cmp(&a.bitrate_bps))
                .then_with(|| b.file_size.cmp(&a.file_size))
                .then_with(|| a.file_id.cmp(&b.file_id))
        });

        let tier_order = oracle_tier_order(&c.tier);
        let (band, band_order) = oracle_savings_band(c.reclaimable_bytes);
        let random_hex = oracle_random_key_hex(seed, &[&c.tier, band], &c.cluster_id);
        ready.push(ReadyCluster {
            cluster_id: c.cluster_id.clone(),
            tier: c.tier.clone(),
            tier_order,
            savings_band: band.to_owned(),
            savings_band_order: band_order,
            random_hex,
            members,
        });
    }

    ready.sort_by(|a, b| {
        a.tier_order
            .cmp(&b.tier_order)
            .then_with(|| a.tier.cmp(&b.tier))
            .then_with(|| a.savings_band_order.cmp(&b.savings_band_order))
            .then_with(|| a.savings_band.cmp(&b.savings_band))
            .then_with(|| a.random_hex.cmp(&b.random_hex))
            .then_with(|| a.cluster_id.cmp(&b.cluster_id))
    });

    let mut rows = Vec::new();
    for c in ready {
        let valid_member_count = c.members.len() as u64;
        for (idx, (m, work_ids)) in c.members.into_iter().enumerate() {
            rows.push(OracleSimilarRow {
                row_id: format!("{}:{}", c.cluster_id, m.file_id),
                cluster_id: c.cluster_id.clone(),
                file_id: m.file_id,
                tier: c.tier.clone(),
                savings_band: c.savings_band.clone(),
                clarity_rank: (idx as i64) + 1,
                valid_member_count,
                work_ids,
            });
        }
    }
    rows
}

/// Independent section-header computer for a page slice `[start..end]` over `all_group_paths`.
fn oracle_expected_sections(
    all_group_paths: &[Vec<String>],
    start: usize,
    end: usize,
) -> Vec<(usize, String, Vec<String>, bool, u64)> {
    let mut totals: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    for path in all_group_paths {
        for lvl in 0..path.len() {
            *totals.entry(path[..=lvl].to_vec()).or_insert(0) += 1;
        }
    }
    let prev_path = if start > 0 {
        Some(&all_group_paths[start - 1])
    } else {
        None
    };
    let mut active: Vec<String> = Vec::new();
    let mut sections = Vec::new();
    for (row_idx, path) in all_group_paths[start..end].iter().enumerate() {
        for (lvl, key) in path.iter().enumerate() {
            let matches = active.len() > lvl && &active[lvl] == key;
            if !matches {
                let prefix = path[..=lvl].to_vec();
                let continued = row_idx == 0
                    && prev_path.is_some_and(|p| p.len() > lvl && p[..=lvl] == prefix[..]);
                let total = totals[&prefix];
                sections.push((lvl, key.clone(), prefix, continued, total));
                active.truncate(lvl);
                active.push(key.clone());
            }
        }
    }
    sections
}

fn assert_sections_match(
    actual: &[ViewSectionHeader],
    all_group_paths: &[Vec<String>],
    start: usize,
    end: usize,
    context: &str,
) {
    let expected = oracle_expected_sections(all_group_paths, start, end);
    let actual_tuples: Vec<(usize, String, Vec<String>, bool, u64)> = actual
        .iter()
        .map(|s| {
            (
                s.level,
                s.group_key.clone(),
                s.path.clone(),
                s.continued_from_previous,
                s.total_items,
            )
        })
        .collect();
    assert_eq!(
        actual_tuples, expected,
        "{context}: section header mismatch"
    );
}

/// Paginate forward through every page, asserting 100% parity against `expected_row_ids`
/// and section headers, then step backward from the final page all the way to page 0.
async fn verify_forward_and_backward_pages(
    library: &Library,
    spec: &ViewSpec,
    scope: ItemQueryScope,
    page_size: u32,
    expected_row_ids: &[String],
    expected_group_paths: &[Vec<String>],
    label: &str,
) -> Vec<ViewQueryPage> {
    let engine = library.view_engine();
    let mut forward_pages = Vec::new();
    let mut cursor: Option<String> = None;
    let mut offset = 0usize;
    let mut seen_ids = BTreeSet::new();

    loop {
        let page = engine
            .query_spec(
                spec,
                ViewQueryRequest {
                    scope: scope.clone(),
                    cursor: cursor.clone(),
                    anchor: None,
                    expected_read_version: None,
                    limit: page_size,
                },
            )
            .await
            .unwrap_or_else(|e| panic!("{label}: forward query at offset {offset} failed: {e}"));

        assert_eq!(
            page.total_rows,
            expected_row_ids.len() as u64,
            "{label}: total_rows mismatch"
        );
        let end = (offset + page_size as usize).min(expected_row_ids.len());
        let actual_ids: Vec<String> = page.rows.iter().map(|r| r.row_id.clone()).collect();
        assert_eq!(
            actual_ids,
            &expected_row_ids[offset..end],
            "{label}: forward page rows mismatch at [{offset}..{end}]"
        );
        for id in &actual_ids {
            assert!(
                seen_ids.insert(id.clone()),
                "{label}: duplicate row_id `{id}`"
            );
        }
        assert_sections_match(
            &page.sections,
            expected_group_paths,
            offset,
            end,
            &format!("{label} forward[{offset}..{end}]"),
        );

        let expect_more = end < expected_row_ids.len();
        assert_eq!(page.has_more, expect_more, "{label}: has_more mismatch");
        assert_eq!(
            page.has_previous,
            offset > 0,
            "{label}: has_previous mismatch"
        );
        assert_eq!(page.next_cursor.is_some(), expect_more);
        assert_eq!(page.prev_cursor.is_some(), offset > 0);

        cursor = page.next_cursor.clone();
        forward_pages.push(page);
        offset = end;
        if !expect_more {
            break;
        }
    }
    assert_eq!(seen_ids.len(), expected_row_ids.len());

    // Walk backward from the final page all the way back to page 0!
    if forward_pages.len() > 1 {
        let mut prev_cursor = forward_pages.last().unwrap().prev_cursor.clone();
        let mut expected_end = expected_row_ids.len() - forward_pages.last().unwrap().rows.len();
        let mut page_idx = forward_pages.len() - 1;
        while let Some(tok) = prev_cursor {
            page_idx -= 1;
            let back_page = engine
                .query_spec(
                    spec,
                    ViewQueryRequest {
                        scope: scope.clone(),
                        cursor: Some(tok),
                        anchor: None,
                        expected_read_version: None,
                        limit: page_size,
                    },
                )
                .await
                .unwrap_or_else(|e| panic!("{label}: backward query failed: {e}"));
            let expected_start = expected_end.saturating_sub(page_size as usize);
            let actual_ids: Vec<String> = back_page.rows.iter().map(|r| r.row_id.clone()).collect();
            assert_eq!(
                actual_ids,
                &expected_row_ids[expected_start..expected_end],
                "{label}: backward page mismatch at [{expected_start}..{expected_end}]"
            );
            assert_sections_match(
                &back_page.sections,
                expected_group_paths,
                expected_start,
                expected_end,
                &format!("{label} backward[{expected_start}..{expected_end}]"),
            );
            assert_eq!(
                actual_ids,
                forward_pages[page_idx]
                    .rows
                    .iter()
                    .map(|r| r.row_id.clone())
                    .collect::<Vec<_>>(),
                "{label}: backward page did not reproduce forward page {page_idx}"
            );
            expected_end = expected_start;
            prev_cursor = back_page.prev_cursor;
        }
        assert_eq!(expected_end, 0, "{label}: backward traversal stopped early");
        assert_eq!(page_idx, 0);
    }

    forward_pages
}

// ============================================================================
// Seed helpers for Test 1 (e02_oracle_exhaustive_edge_cases)
// ============================================================================

struct ArtifactSeed<'a> {
    title: &'a str,
    media_kind: &'a str,
    media_mime: &'a str,
    media_role: &'a str,
    page_ordinal: i64,
    latest_import_ms: Option<i64>,
    first_import_ms: Option<i64>,
    reps: Vec<(&'a str, &'a str, bool, u64)>,
}

async fn seed_work(
    library: &Library,
    title: &str,
    rating100: Option<i64>,
    external_id: Option<ExternalId>,
    artifacts: Vec<ArtifactSeed<'_>>,
) -> (OracleWork, Vec<String>, Vec<String>) {
    let mut work_props: ItemProperties = [(SOURCE_PROVIDER.into(), "e02-fixture".into())].into();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    if let Some(ext) = external_id {
        work_props.insert(EXTERNAL_ID_PROPERTY.into(), ext.key().unwrap().into());
    }
    let mut muts = vec![ItemMutation::Create {
        temp_id: "w".into(),
        kind: ItemContentKind::Metadata,
        types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
        title: title.into(),
        properties: work_props,
        file: None,
    }];
    let mut art_meta = Vec::new();
    let mut all_file_temps = Vec::new();
    for (ai, art) in artifacts.into_iter().enumerate() {
        let a_tmp = format!("a{ai}");
        let mut a_props: ItemProperties = [
            (MEDIA_KIND.into(), art.media_kind.into()),
            (MEDIA_MIME.into(), art.media_mime.into()),
            (MEDIA_ROLE.into(), art.media_role.into()),
            (PAGE_ORDINAL.into(), art.page_ordinal.into()),
        ]
        .into();
        if let Some(ms) = art.latest_import_ms {
            a_props.insert(TimeField::LatestImport.property().into(), ms.into());
        }
        if let Some(ms) = art.first_import_ms {
            a_props.insert(TimeField::FirstImport.property().into(), ms.into());
        }
        muts.push(ItemMutation::Create {
            temp_id: a_tmp.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: art.title.into(),
            properties: a_props,
            file: None,
        });
        muts.push(ItemMutation::Link {
            temp_id: format!("wa{ai}"),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp(a_tmp.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "e02-fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        let mut rep_temps = Vec::new();
        for (fi, (fname, vkey, pref, size)) in art.reps.into_iter().enumerate() {
            let f_tmp = format!("f{ai}_{fi}");
            let hash = blake3::hash(format!("{title}:{ai}:{fi}:{fname}:{size}").as_bytes())
                .to_hex()
                .to_string();
            let pres = serde_json::to_value(PresentationFacts {
                original_name: Some(fname.into()),
                ..Default::default()
            })
            .unwrap();
            muts.push(ItemMutation::Create {
                temp_id: f_tmp.clone(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: fname.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash,
                    size,
                    media_type: art.media_mime.into(),
                }),
            });
            muts.push(ItemMutation::Link {
                temp_id: format!("af{ai}_{fi}"),
                parent: ItemRef::Temp(a_tmp.clone()),
                child: ItemRef::Temp(f_tmp.clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: [
                    (SOURCE_PROPERTY.into(), "e02-fixture".into()),
                    (CONFIRMED_PROPERTY.into(), true.into()),
                    (MEDIA_ROLE.into(), art.media_role.into()),
                    (VARIANT_KEY.into(), vkey.into()),
                    (IS_PREFERRED.into(), pref.into()),
                    (PRESENTATION_FACTS.into(), pres),
                ]
                .into(),
                order: ItemOrderTarget::End,
            });
            rep_temps.push((f_tmp.clone(), size));
            all_file_temps.push(f_tmp);
        }
        art_meta.push((
            a_tmp,
            art.media_kind.to_owned(),
            art.media_role.to_owned(),
            art.latest_import_ms,
            art.first_import_ms,
            rep_temps,
        ));
    }

    let res = library.apply(new_id(), None, muts).await.unwrap();
    let work_id = res.created_items["w"].clone();
    let mut oracle_arts = Vec::new();
    let mut art_ids = Vec::new();
    for (a_tmp, media_kind, media_role, latest_import_ms, first_import_ms, rep_temps) in art_meta {
        let aid = res.created_items[&a_tmp].clone();
        art_ids.push(aid.clone());
        let reps = rep_temps
            .into_iter()
            .map(|(f_tmp, _size)| OracleFileRep {
                file_id: res.created_items[&f_tmp].clone(),
            })
            .collect();
        oracle_arts.push(OracleArtifact {
            artifact_id: aid,
            media_kind,
            media_role,
            latest_import_ms,
            first_import_ms,
            reps,
        });
    }
    let file_ids = all_file_temps
        .into_iter()
        .map(|t| res.created_items[&t].clone())
        .collect();
    (
        OracleWork {
            work_id,
            title: title.to_owned(),
            rating100,
            artifacts: oracle_arts,
            authors: Vec::new(),
            tags: Vec::new(),
            collections: Vec::new(),
        },
        art_ids,
        file_ids,
    )
}

#[allow(clippy::too_many_arguments)]
async fn seed_sim_file_work(
    library: &Library,
    title: &str,
    size: u64,
    clarity_score: i64,
    clarity_grade: &str,
    eff_res: i64,
    bitrate: i64,
    import_ms: Option<i64>,
    rating100: Option<i64>,
) -> (OracleWork, String, String) {
    let hash =
        blake3::hash(format!("sim:{title}:{size}:{clarity_score}:{eff_res}:{bitrate}").as_bytes())
            .to_hex()
            .to_string();
    let mut work_props: ItemProperties = [(SOURCE_PROVIDER.into(), "e02-sim".into())].into();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    let mut art_props: ItemProperties = [
        (MEDIA_KIND.into(), "video".into()),
        (MEDIA_MIME.into(), "video/mp4".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (PAGE_ORDINAL.into(), 1.into()),
    ]
    .into();
    if let Some(ms) = import_ms {
        art_props.insert(TimeField::LatestImport.property().into(), ms.into());
    }
    let file_props: ItemProperties = [
        (MEDIA_CLARITY_SCORE.into(), clarity_score.into()),
        (MEDIA_CLARITY_GRADE.into(), clarity_grade.into()),
        (MEDIA_EFFECTIVE_RESOLUTION.into(), eff_res.into()),
        (MEDIA_BITRATE_BPS.into(), bitrate.into()),
        (MEDIA_ANALYSIS_VERSION.into(), 2.into()),
    ]
    .into();
    let res = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: format!("Work {title}"),
                    properties: work_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: format!("Art {title}"),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: title.into(),
                    properties: file_props,
                    file: Some(ItemFile {
                        hash,
                        size,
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
                        (SOURCE_PROPERTY.into(), "e02-sim".into()),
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
                        (SOURCE_PROPERTY.into(), "e02-sim".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let wid = res.created_items["w"].clone();
    let aid = res.created_items["a"].clone();
    let fid = res.created_items["f"].clone();
    let ow = OracleWork {
        work_id: wid,
        title: format!("Work {title}"),
        rating100,
        artifacts: vec![OracleArtifact {
            artifact_id: aid.clone(),
            media_kind: "video".into(),
            media_role: "primary".into(),
            latest_import_ms: import_ms,
            first_import_ms: None,
            reps: vec![OracleFileRep {
                file_id: fid.clone(),
            }],
        }],
        authors: Vec::new(),
        tags: Vec::new(),
        collections: Vec::new(),
    };
    (ow, aid, fid)
}

struct SimEdgeInput {
    file_id: String,
    file_size: u64,
    rank: i64,
    ordinal: i64,
    clarity_score: i64,
    clarity_grade: &'static str,
    eff_res: i64,
    bitrate_bps: i64,
}

async fn seed_cluster_batched(
    library: &Library,
    cluster_key: &str,
    cluster_num: i64,
    tier: &str,
    reclaimable_bytes: u64,
    members: Vec<SimEdgeInput>,
) -> OracleCluster {
    let created = library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "c".into(),
                kind: ItemContentKind::Metadata,
                types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                title: cluster_key.into(),
                properties: [
                    (SIM_TIER.into(), tier.into()),
                    (
                        SIM_RECLAIMABLE_BYTES.into(),
                        i64::try_from(reclaimable_bytes).unwrap().into(),
                    ),
                    (SIM_CLUSTER_KEY.into(), cluster_key.into()),
                    (SIM_CLUSTER_NUM.into(), cluster_num.into()),
                    (SIM_ALGO_VERSION.into(), 3.into()),
                    (SIM_MEDIA_KIND.into(), "video".into()),
                ]
                .into(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let cluster_id = created.created_items["c"].clone();
    let mut oracle_edges = Vec::with_capacity(members.len());

    // Link in batches of 64 to comfortably stay within mutation limits even for 132+ files.
    for (chunk_idx, chunk) in members.chunks(64).enumerate() {
        let mut muts = Vec::with_capacity(chunk.len());
        let mut temps = Vec::with_capacity(chunk.len());
        for (i, m) in chunk.iter().enumerate() {
            let tmp = format!("e_{chunk_idx}_{i}");
            muts.push(ItemMutation::Link {
                temp_id: tmp.clone(),
                parent: ItemRef::Id(cluster_id.clone()),
                child: ItemRef::Id(m.file_id.clone()),
                relation: SIMILARITY_MEMBER_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: [
                    (SIM_RANK.into(), m.rank.into()),
                    (SIM_SORT_ORDINAL.into(), m.ordinal.into()),
                    (SIM_CLARITY_SCORE.into(), m.clarity_score.into()),
                    (SIM_CLARITY_GRADE.into(), m.clarity_grade.into()),
                    (SIM_EFFECTIVE_RESOLUTION.into(), m.eff_res.into()),
                ]
                .into(),
                order: ItemOrderTarget::End,
            });
            temps.push(tmp);
        }
        let res = library.apply(new_id(), None, muts).await.unwrap();
        for (tmp, m) in temps.into_iter().zip(chunk.iter()) {
            oracle_edges.push(OracleClusterEdge {
                edge_id: res.created_edges[&tmp].clone(),
                file_id: m.file_id.clone(),
                file_size: m.file_size,
                orig_rank: m.rank,
                orig_ordinal: m.ordinal,
                clarity_score: m.clarity_score,
                effective_resolution: m.eff_res,
                bitrate_bps: m.bitrate_bps,
            });
        }
    }

    OracleCluster {
        cluster_id,
        tier: tier.to_owned(),
        reclaimable_bytes,
        edges: oracle_edges,
    }
}

fn find_inverting_seed(parent_scope: &[&str], a: &str, b: &str, avoid: &str) -> String {
    let orig_lt = oracle_random_key_hex(avoid, parent_scope, a)
        < oracle_random_key_hex(avoid, parent_scope, b);
    for i in 0..10_000u32 {
        let candidate = format!("rerand-{i:04}");
        if candidate == avoid {
            continue;
        }
        let new_lt = oracle_random_key_hex(&candidate, parent_scope, a)
            < oracle_random_key_hex(&candidate, parent_scope, b);
        if new_lt != orig_lt {
            return candidate;
        }
    }
    panic!("failed to find inverting deterministic seed");
}

fn run_async_on_large_stack<F, Fut>(worker_threads: usize, f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let handle = std::thread::Builder::new()
        .name("trove-bench-test".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(worker_threads)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("build tokio runtime");
            rt.block_on(f());
        })
        .expect("spawn test thread");
    if let Err(payload) = handle.join() {
        std::panic::resume_unwind(payload);
    }
}

// ============================================================================
// TEST 1: E02 Exhaustive Edge-Cases & Independent Oracle Parity
// ============================================================================

#[test]
fn e02_oracle_exhaustive_edge_cases() {
    run_async_on_large_stack(2, e02_oracle_exhaustive_edge_cases_inner);
}

async fn e02_oracle_exhaustive_edge_cases_inner() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_provisioned_library(&dir, "e02-oracle").await;

    // 0) Verify CatalogSearch/Readiness before index rebuild reports not caught up.
    let pre_readiness = library.catalog().search_readiness().await.unwrap();
    assert!(!pre_readiness.index_caught_up);

    let mut oracle_works: Vec<OracleWork> = Vec::new();
    let mut oracle_clusters: Vec<OracleCluster> = Vec::new();

    // 1) Cross-day mixed-media Work:
    //    - img-1 on 2026-03-10T10:00:00+08:00 with TWO encodings (orig preferred + webp -> 1 Artifact!)
    //    - img-2 on 2026-03-10T18:00:00+08:00
    //    - vid-3 on 2026-03-11T00:00:00+08:00 (exact Asia/Shanghai midnight -> day 2!)
    //    - cover-0 on 2026-03-12T00:00:00+08:00 (media_role="cover" -> MUST NOT affect day or count!)
    let (mut w_cross, w_cross_arts, w_cross_files) = seed_work(
        &library,
        "Cross-Day Mixed Work",
        Some(80),
        None,
        vec![
            ArtifactSeed {
                title: "img-1",
                media_kind: "image",
                media_mime: "image/jpeg",
                media_role: "primary",
                page_ordinal: 1,
                latest_import_ms: Some(shanghai_ms(2026, 3, 10, 10, 0, 0)),
                first_import_ms: None,
                reps: vec![
                    ("img1.jpg", "original", true, 5000),
                    ("img1.webp", "webp", false, 2000),
                ],
            },
            ArtifactSeed {
                title: "img-2",
                media_kind: "image",
                media_mime: "image/jpeg",
                media_role: "primary",
                page_ordinal: 2,
                latest_import_ms: Some(shanghai_ms(2026, 3, 10, 18, 0, 0)),
                first_import_ms: None,
                reps: vec![("img2.jpg", "original", true, 4000)],
            },
            ArtifactSeed {
                title: "vid-3",
                media_kind: "video",
                media_mime: "video/mp4",
                media_role: "primary",
                page_ordinal: 3,
                latest_import_ms: Some(shanghai_ms(2026, 3, 11, 0, 0, 0)),
                first_import_ms: None,
                reps: vec![("vid3.mp4", "original", true, 90_000)],
            },
            ArtifactSeed {
                title: "cover-0",
                media_kind: "image",
                media_mime: "image/jpeg",
                media_role: "cover",
                page_ordinal: 0,
                latest_import_ms: Some(shanghai_ms(2026, 3, 12, 0, 0, 0)),
                first_import_ms: None,
                reps: vec![("cover.jpg", "original", true, 1200)],
            },
        ],
    )
    .await;

    // Attach BOTH in-scope and out-of-scope Author / Tag / Collection to w_cross (P0-04 zero leakage).
    let rel_created = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "auth_in".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), AUTHOR_TYPE.into()],
                    title: "Author InScope".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "auth_out".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), AUTHOR_TYPE.into()],
                    title: "Author Secret".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "tag_in".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), TAG_TYPE.into()],
                    title: "Tag InScope".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "tag_out".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), TAG_TYPE.into()],
                    title: "Tag Secret".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "col_in".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), COLLECTION_TYPE.into()],
                    title: "Collection InScope".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "col_out".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), COLLECTION_TYPE.into()],
                    title: "AAA Collection Secret".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "l_ai".into(),
                    parent: ItemRef::Temp("auth_in".into()),
                    child: ItemRef::Id(w_cross.work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_ao".into(),
                    parent: ItemRef::Temp("auth_out".into()),
                    child: ItemRef::Id(w_cross.work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_ti".into(),
                    parent: ItemRef::Id(w_cross.work_id.clone()),
                    child: ItemRef::Temp("tag_in".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_to".into(),
                    parent: ItemRef::Id(w_cross.work_id.clone()),
                    child: ItemRef::Temp("tag_out".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_ci".into(),
                    parent: ItemRef::Temp("col_in".into()),
                    child: ItemRef::Id(w_cross.work_id.clone()),
                    relation: IN_COLLECTION_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_co".into(),
                    parent: ItemRef::Temp("col_out".into()),
                    child: ItemRef::Id(w_cross.work_id.clone()),
                    relation: IN_COLLECTION_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let auth_in_id = rel_created.created_items["auth_in"].clone();
    let tag_in_id = rel_created.created_items["tag_in"].clone();
    let col_in_id = rel_created.created_items["col_in"].clone();
    w_cross.authors = vec![
        (auth_in_id.clone(), "Author InScope".into()),
        (
            rel_created.created_items["auth_out"].clone(),
            "Author Secret".into(),
        ),
    ];
    w_cross.tags = vec![
        (tag_in_id.clone(), "Tag InScope".into()),
        (
            rel_created.created_items["tag_out"].clone(),
            "Tag Secret".into(),
        ),
    ];
    w_cross.collections = vec![
        (col_in_id.clone(), "Collection InScope".into()),
        (
            rel_created.created_items["col_out"].clone(),
            "AAA Collection Secret".into(),
        ),
    ];
    let w_cross_id = w_cross.work_id.clone();
    oracle_works.push(w_cross);

    // 2) Rating boundary & tie cases + midnight boundary + FirstImport fallback + Undated + Search anchor:
    let (w_79, _, _) = seed_work(
        &library,
        "Boundary 79 Pre-Midnight",
        Some(79),
        None,
        vec![ArtifactSeed {
            title: "b79",
            media_kind: "image",
            media_mime: "image/png",
            media_role: "primary",
            page_ordinal: 1,
            latest_import_ms: Some(shanghai_ms(2026, 3, 10, 23, 59, 59)),
            first_import_ms: None,
            reps: vec![("b79.png", "original", true, 3000)],
        }],
    )
    .await;
    let w_79_id = w_79.work_id.clone();
    oracle_works.push(w_79);

    let (w_hist_zero, _, _) = seed_work(
        &library,
        "Historical Zero Rating",
        Some(0),
        None,
        vec![ArtifactSeed {
            title: "hz",
            media_kind: "image",
            media_mime: "image/jpeg",
            media_role: "primary",
            page_ordinal: 1,
            latest_import_ms: Some(shanghai_ms(2026, 3, 10, 12, 0, 0)),
            first_import_ms: None,
            reps: vec![("hz.jpg", "original", true, 2500)],
        }],
    )
    .await;
    let w_hist_zero_id = w_hist_zero.work_id.clone();
    oracle_works.push(w_hist_zero);

    let (w_unrated, _, _) = seed_work(
        &library,
        "Strictly Unrated Work",
        None,
        None,
        vec![ArtifactSeed {
            title: "unr",
            media_kind: "image",
            media_mime: "image/jpeg",
            media_role: "primary",
            page_ordinal: 1,
            latest_import_ms: Some(shanghai_ms(2026, 3, 10, 11, 0, 0)),
            first_import_ms: None,
            reps: vec![("unr.jpg", "original", true, 2100)],
        }],
    )
    .await;
    let w_unrated_id = w_unrated.work_id.clone();
    oracle_works.push(w_unrated);

    // Identical rating=80, identical timestamp, identical title -> broken strictly by work_id ASC!
    let tie_ms = shanghai_ms(2026, 3, 10, 15, 0, 0);
    for idx in 0..2 {
        let (wt, _, _) = seed_work(
            &library,
            "Identical Tie Title",
            Some(80),
            None,
            vec![ArtifactSeed {
                title: "tie",
                media_kind: "image",
                media_mime: "image/jpeg",
                media_role: "primary",
                page_ordinal: 1,
                latest_import_ms: Some(tie_ms),
                first_import_ms: None,
                reps: vec![(
                    if idx == 0 { "t0.jpg" } else { "t1.jpg" },
                    "original",
                    true,
                    1800,
                )],
            }],
        )
        .await;
        oracle_works.push(wt);
    }

    let (w_100, _, _) = seed_work(
        &library,
        "重庆夜景 Five Star",
        Some(100),
        Some(ExternalId {
            namespace: "e02.public".into(),
            value: "EX-991".into(),
        }),
        vec![ArtifactSeed {
            title: "cq",
            media_kind: "video",
            media_mime: "video/mp4",
            media_role: "primary",
            page_ordinal: 1,
            latest_import_ms: Some(shanghai_ms(2026, 3, 10, 20, 0, 0)),
            first_import_ms: None,
            reps: vec![("cq.mp4", "original", true, 50_000)],
        }],
    )
    .await;
    let w_100_id = w_100.work_id.clone();
    oracle_works.push(w_100);

    let (w_first_only, _, _) = seed_work(
        &library,
        "FirstImport Fallback Work",
        Some(40),
        None,
        vec![ArtifactSeed {
            title: "fi",
            media_kind: "image",
            media_mime: "image/jpeg",
            media_role: "primary",
            page_ordinal: 1,
            latest_import_ms: None,
            first_import_ms: Some(shanghai_ms(2026, 3, 9, 12, 0, 0)),
            reps: vec![("fi.jpg", "original", true, 1400)],
        }],
    )
    .await;
    oracle_works.push(w_first_only);

    let (w_undated, _, _) = seed_work(
        &library,
        "Undated Work Unknown Group",
        Some(60),
        None,
        vec![ArtifactSeed {
            title: "ud",
            media_kind: "image",
            media_mime: "image/jpeg",
            media_role: "primary",
            page_ordinal: 1,
            latest_import_ms: None,
            first_import_ms: None,
            reps: vec![("ud.jpg", "original", true, 1100)],
        }],
    )
    .await;
    let w_undated_id = w_undated.work_id.clone();
    oracle_works.push(w_undated);

    // 3) Multi-Work shared File: TWO Works each binding the EXACT SAME File item!
    let shared_res = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "wa".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Shared Owner A".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "e02-fixture".into()),
                        (RATING100.into(), 80.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "wb".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Shared Owner B (OutOfScope)".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "e02-fixture".into()),
                        (RATING100.into(), 100.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "aa".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Art Shared A".into(),
                    properties: [
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            TimeField::LatestImport.property().into(),
                            shanghai_ms(2026, 3, 10, 9, 0, 0).into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "ab".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Art Shared B".into(),
                    properties: [
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            TimeField::LatestImport.property().into(),
                            shanghai_ms(2026, 3, 10, 9, 5, 0).into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_shared".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "shared-clip.mp4".into(),
                    properties: [
                        (MEDIA_CLARITY_SCORE.into(), 92.into()),
                        (MEDIA_CLARITY_GRADE.into(), "A".into()),
                        (MEDIA_EFFECTIVE_RESOLUTION.into(), 2_073_600.into()),
                        (MEDIA_BITRATE_BPS.into(), 8_000_000.into()),
                        (MEDIA_ANALYSIS_VERSION.into(), 2.into()),
                    ]
                    .into(),
                    file: Some(ItemFile {
                        hash: blake3::hash(b"shared-clip-bytes").to_hex().to_string(),
                        size: 55_000_000,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "l_wa".into(),
                    parent: ItemRef::Temp("wa".into()),
                    child: ItemRef::Temp("aa".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_wb".into(),
                    parent: ItemRef::Temp("wb".into()),
                    child: ItemRef::Temp("ab".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_afa".into(),
                    parent: ItemRef::Temp("aa".into()),
                    child: ItemRef::Temp("f_shared".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_afb".into(),
                    parent: ItemRef::Temp("ab".into()),
                    child: ItemRef::Temp("f_shared".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let w_shared_a_id = shared_res.created_items["wa"].clone();
    let w_shared_b_id = shared_res.created_items["wb"].clone();
    let a_shared_a_id = shared_res.created_items["aa"].clone();
    let a_shared_b_id = shared_res.created_items["ab"].clone();
    let f_shared_id = shared_res.created_items["f_shared"].clone();
    oracle_works.push(OracleWork {
        work_id: w_shared_a_id.clone(),
        title: "Shared Owner A".into(),
        rating100: Some(80),
        artifacts: vec![OracleArtifact {
            artifact_id: a_shared_a_id.clone(),
            media_kind: "video".into(),
            media_role: "primary".into(),
            latest_import_ms: Some(shanghai_ms(2026, 3, 10, 9, 0, 0)),
            first_import_ms: None,
            reps: vec![OracleFileRep {
                file_id: f_shared_id.clone(),
            }],
        }],
        authors: Vec::new(),
        tags: Vec::new(),
        collections: Vec::new(),
    });
    oracle_works.push(OracleWork {
        work_id: w_shared_b_id.clone(),
        title: "Shared Owner B (OutOfScope)".into(),
        rating100: Some(100),
        artifacts: vec![OracleArtifact {
            artifact_id: a_shared_b_id,
            media_kind: "video".into(),
            media_role: "primary".into(),
            latest_import_ms: Some(shanghai_ms(2026, 3, 10, 9, 5, 0)),
            first_import_ms: None,
            reps: vec![OracleFileRep {
                file_id: f_shared_id.clone(),
            }],
        }],
        authors: Vec::new(),
        tags: Vec::new(),
        collections: Vec::new(),
    });

    // 4) Seed Similar clusters across ALL 4 tiers & ALL 5 exact GiB/MiB savings bands,
    //    INCLUDING a 132-file cluster (>= 129 files -> 3 consecutive 64-row pages!)
    //    plus duplicate edge, zero-byte file, unbound orphan file, and singleton cluster!
    let mut big_cluster_inputs = Vec::with_capacity(135);
    let mut big_cluster_file_ids = Vec::with_capacity(132);
    for i in 0..132usize {
        // Introduce deliberate clarity ties every 6 items so resolution, bitrate, size, and file_id ASC are exercised.
        let clarity_score = 100 - (i as i64 / 3);
        let eff_res = if i % 6 == 0 { 2_073_600 } else { 921_600 };
        let bitrate = if i % 4 == 0 { 12_000_000 } else { 6_000_000 };
        let size = 40 * MIB + ((132 - i) as u64) * 1024;
        let (ow, _aid, fid) = seed_sim_file_work(
            &library,
            &format!("big132-{i:03}.mp4"),
            size,
            clarity_score,
            if clarity_score >= 85 { "A" } else { "B" },
            eff_res,
            bitrate,
            Some(shanghai_ms(2026, 3, 8, 8, (i % 60) as i64, (i / 60) as i64)),
            if i % 2 == 0 {
                Some(((i % 5) as i64 + 1) * 20)
            } else {
                None
            },
        )
        .await;
        oracle_works.push(ow);
        big_cluster_file_ids.push(fid.clone());
        big_cluster_inputs.push(SimEdgeInput {
            file_id: fid,
            file_size: size,
            rank: (i as i64) + 1,
            ordinal: (i as i64) + 1,
            clarity_score,
            clarity_grade: if clarity_score >= 85 { "A" } else { "B" },
            eff_res,
            bitrate_bps: bitrate,
        });
    }
    // Add 1 duplicate edge to big132[0], 1 zero-byte file, and 1 unbound orphan file to the 132-file cluster.
    let noise_res = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "zero_f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "zero-byte.mp4".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: blake3::hash(b"").to_hex().to_string(),
                        size: 0,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "orphan_f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "unbound-orphan.mp4".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: blake3::hash(b"orphan-video").to_hex().to_string(),
                        size: 10 * MIB,
                        media_type: "video/mp4".into(),
                    }),
                },
            ],
        )
        .await
        .unwrap();
    big_cluster_inputs.push(SimEdgeInput {
        file_id: big_cluster_file_ids[0].clone(),
        file_size: 40 * MIB + 132 * 1024,
        rank: 999,
        ordinal: 999,
        clarity_score: 100,
        clarity_grade: "A",
        eff_res: 2_073_600,
        bitrate_bps: 12_000_000,
    });
    big_cluster_inputs.push(SimEdgeInput {
        file_id: noise_res.created_items["zero_f"].clone(),
        file_size: 0,
        rank: 200,
        ordinal: 200,
        clarity_score: 99,
        clarity_grade: "A",
        eff_res: 2_073_600,
        bitrate_bps: 12_000_000,
    });
    big_cluster_inputs.push(SimEdgeInput {
        file_id: noise_res.created_items["orphan_f"].clone(),
        file_size: 10 * MIB,
        rank: 201,
        ordinal: 201,
        clarity_score: 99,
        clarity_grade: "A",
        eff_res: 2_073_600,
        bitrate_bps: 12_000_000,
    });

    let c_big132 = seed_cluster_batched(
        &library,
        "G00001-big132",
        1,
        SIM_TIER_EXACT,
        2 * GIB + 64 * MIB,
        big_cluster_inputs,
    )
    .await;
    let c_big132_id = c_big132.cluster_id.clone();
    oracle_clusters.push(c_big132);

    // Exact boundary clusters across ALL 5 savings bands and ALL 4 similarity tiers:
    let boundary_cases: &[(&str, &str, u64)] = &[
        ("G00002-exact-2gib", SIM_TIER_EXACT, 2 * GIB),
        ("G00003-exact-2gib-1", SIM_TIER_EXACT, 2 * GIB - 1),
        ("G00004-exact-500mib", SIM_TIER_EXACT, 500 * MIB),
        ("G00005-exact-500mib-1", SIM_TIER_EXACT, 500 * MIB - 1),
        ("G00006-exact-200mib", SIM_TIER_EXACT, 200 * MIB),
        ("G00007-exact-200mib-1", SIM_TIER_EXACT, 200 * MIB - 1),
        ("G00008-exact-50mib", SIM_TIER_EXACT, 50 * MIB),
        ("G00009-exact-50mib-1", SIM_TIER_EXACT, 50 * MIB - 1),
        ("G00010-exact-zero", SIM_TIER_EXACT, 0),
        ("G00011-high-sim", SIM_TIER_HIGH_SIMILAR, 600 * MIB),
        ("G00012-clip-overlap", SIM_TIER_CLIP_OVERLAP, 250 * MIB),
        ("G00013-edit-match", SIM_TIER_EDIT_MATCH, 75 * MIB),
    ];
    let mut band_500m_cluster_ids = Vec::new();
    let mut scoped_cluster_id = String::new();
    let mut scoped_partner_work_id = String::new();
    let mut scoped_partner_art_id = String::new();
    let mut scoped_partner_file_id = String::new();

    for (idx, &(ckey, tier, bytes)) in boundary_cases.iter().enumerate() {
        let (ow1, aid1, fid1) = seed_sim_file_work(
            &library,
            &format!("{ckey}-a.mp4"),
            60 * MIB,
            95,
            "A",
            2_073_600,
            10_000_000,
            Some(shanghai_ms(2026, 3, 7, 10, idx as i64, 0)),
            Some(80),
        )
        .await;
        let (ow2, _aid2, fid2) = seed_sim_file_work(
            &library,
            &format!("{ckey}-b.mp4"),
            45 * MIB,
            70,
            "B",
            921_600,
            5_000_000,
            Some(shanghai_ms(2026, 3, 7, 11, idx as i64, 0)),
            None,
        )
        .await;
        oracle_works.push(ow1);
        oracle_works.push(ow2);
        let c = seed_cluster_batched(
            &library,
            ckey,
            (idx as i64) + 2,
            tier,
            bytes,
            vec![
                SimEdgeInput {
                    file_id: fid1.clone(),
                    file_size: 60 * MIB,
                    rank: 1,
                    ordinal: 1,
                    clarity_score: 95,
                    clarity_grade: "A",
                    eff_res: 2_073_600,
                    bitrate_bps: 10_000_000,
                },
                SimEdgeInput {
                    file_id: fid2,
                    file_size: 45 * MIB,
                    rank: 2,
                    ordinal: 2,
                    clarity_score: 70,
                    clarity_grade: "B",
                    eff_res: 921_600,
                    bitrate_bps: 5_000_000,
                },
            ],
        )
        .await;
        if tier == SIM_TIER_EXACT && oracle_savings_band(bytes).0 == SIM_SAVINGS_500MB_2GB {
            band_500m_cluster_ids.push(c.cluster_id.clone());
        }
        oracle_clusters.push(c);

        if idx == 0 {
            // Also seed a cluster pairing `f_shared` (multi-Work shared File!) with a dedicated partner
            // so we verify multi-Work bindings in `SimilarMemberRow` AND subtree scoping!
            let (owp, aidp, fidp) = seed_sim_file_work(
                &library,
                "shared-partner.mp4",
                50 * MIB,
                88,
                "A",
                2_073_600,
                7_000_000,
                Some(shanghai_ms(2026, 3, 7, 12, 0, 0)),
                Some(60),
            )
            .await;
            scoped_partner_work_id = owp.work_id.clone();
            scoped_partner_art_id = aidp;
            scoped_partner_file_id = fidp.clone();
            oracle_works.push(owp);
            let c_shared = seed_cluster_batched(
                &library,
                "G00099-shared",
                99,
                SIM_TIER_HIGH_SIMILAR,
                800 * MIB,
                vec![
                    SimEdgeInput {
                        file_id: f_shared_id.clone(),
                        file_size: 55_000_000,
                        rank: 1,
                        ordinal: 1,
                        clarity_score: 92,
                        clarity_grade: "A",
                        eff_res: 2_073_600,
                        bitrate_bps: 8_000_000,
                    },
                    SimEdgeInput {
                        file_id: fidp,
                        file_size: 50 * MIB,
                        rank: 2,
                        ordinal: 2,
                        clarity_score: 88,
                        clarity_grade: "A",
                        eff_res: 2_073_600,
                        bitrate_bps: 7_000_000,
                    },
                ],
            )
            .await;
            scoped_cluster_id = c_shared.cluster_id.clone();
            oracle_clusters.push(c_shared);
            let _ = (aid1, fid1);
        }
    }

    // Singleton cluster (only 1 valid file) -> MUST be hidden!
    let (ow_single, _, fid_single) = seed_sim_file_work(
        &library,
        "singleton.mp4",
        30 * MIB,
        90,
        "A",
        921_600,
        5_000_000,
        Some(shanghai_ms(2026, 3, 6, 10, 0, 0)),
        None,
    )
    .await;
    oracle_works.push(ow_single);
    let c_singleton = seed_cluster_batched(
        &library,
        "G00100-singleton",
        100,
        SIM_TIER_EXACT,
        300 * MIB,
        vec![SimEdgeInput {
            file_id: fid_single,
            file_size: 30 * MIB,
            rank: 1,
            ordinal: 1,
            clarity_score: 90,
            clarity_grade: "A",
            eff_res: 921_600,
            bitrate_bps: 5_000_000,
        }],
    )
    .await;
    oracle_clusters.push(c_singleton);

    // 5) Build a nested Directory Subtree with TWO alias bindings to `f_shared` and
    //    ONLY the authorized subset of items (omitting `vid-3`, out-of-scope Authors/Tags/Collections,
    //    `w_shared_b`, and all other clusters -> P0-04 zero leakage under `ItemQueryScope::Reachable`!).
    let subtree_res = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Scoped Root".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "sub".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Scoped Subdir".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "r_sub".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("sub".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "sub".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                // Two distinct alias bindings pointing to the exact same File item `f_shared`!
                ItemMutation::Link {
                    temp_id: "alias_a".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(f_shared_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "alias-a.mp4".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "alias_b".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(f_shared_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "alias-b.mp4".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                // Include w_cross + its 2 image Artifacts & 3 image Files (OMITTING vid-3!), plus in-scope Author/Tag/Collection.
                ItemMutation::Link {
                    temp_id: "s_wc".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(w_cross_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "w_cross".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_a0".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(w_cross_arts[0].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "a0".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_a1".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(w_cross_arts[1].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "a1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_f0".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(w_cross_files[0].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "f0".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_f1".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(w_cross_files[1].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "f1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_f2".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(w_cross_files[2].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "f2".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_ai".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(auth_in_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "auth_in".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_ti".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(tag_in_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "tag_in".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_ci".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(col_in_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "col_in".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                // Include w_shared_a + a_shared_a + scoped_partner + scoped_cluster (OMITTING w_shared_b!).
                ItemMutation::Link {
                    temp_id: "s_wsa".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(w_shared_a_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "wsa".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_asa".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(a_shared_a_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "asa".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_pw".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(scoped_partner_work_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "pw".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_pa".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(scoped_partner_art_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "pa".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_pf".into(),
                    parent: ItemRef::Temp("sub".into()),
                    child: ItemRef::Id(scoped_partner_file_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "pf".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "s_cl".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Id(scoped_cluster_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "cl".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let scope_root_id = subtree_res.created_items["root"].clone();
    let scope_sub_id = subtree_res.created_items["sub"].clone();
    assert_ne!(
        subtree_res.created_edges["alias_a"], subtree_res.created_edges["alias_b"],
        "alias bindings must preserve distinct edge identities"
    );

    let subtree_scope = ItemQueryScope::Reachable {
        root: scope_root_id.clone(),
        relation: DIRECTORY_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: false,
    };
    let subtree_allowed: BTreeSet<String> = [
        scope_sub_id,
        f_shared_id.clone(),
        w_cross_id.clone(),
        w_cross_arts[0].clone(),
        w_cross_arts[1].clone(),
        w_cross_files[0].clone(),
        w_cross_files[1].clone(),
        w_cross_files[2].clone(),
        auth_in_id,
        tag_in_id,
        col_in_id,
        w_shared_a_id.clone(),
        a_shared_a_id,
        scoped_partner_work_id,
        scoped_partner_art_id,
        scoped_partner_file_id,
        scoped_cluster_id.clone(),
    ]
    .into_iter()
    .collect();

    // ========================================================================
    // Oracle Parity Check A: `recent_imports` (All, hasVideo, and Subtree)
    // ========================================================================
    let builtin = presets::app_builtin_views_with_refs(&Default::default(), "seed-alpha".into());
    let recent_spec = builtin
        .iter()
        .find(|p| p.id == "recent_imports")
        .unwrap()
        .spec
        .clone();
    let rated_spec = builtin
        .iter()
        .find(|p| p.id == "rated")
        .unwrap()
        .spec
        .clone();
    let similar_spec = builtin
        .iter()
        .find(|p| p.id == "similar")
        .unwrap()
        .spec
        .clone();

    let mut expected_recent = oracle_aggregate_works(&oracle_works, None);
    oracle_sort_recent_imports(&mut expected_recent);
    assert!(
        expected_recent.len() > DEFAULT_PAGE_SIZE as usize,
        "dataset must span multiple 64-row pages"
    );
    assert_eq!(
        expected_recent.last().unwrap().work_id,
        w_undated_id,
        "undated work must sort strictly last in unknown-date"
    );

    let recent_row_ids: Vec<String> = expected_recent.iter().map(|w| w.work_id.clone()).collect();
    let recent_group_paths: Vec<Vec<String>> = expected_recent
        .iter()
        .map(|w| {
            vec![
                w.import_day
                    .clone()
                    .unwrap_or_else(|| "unknown-date".into()),
            ]
        })
        .collect();
    let recent_pages = verify_forward_and_backward_pages(
        &library,
        &recent_spec,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &recent_row_ids,
        &recent_group_paths,
        "recent_imports(all)",
    )
    .await;

    // Bit-for-bit payload verification across every hydrated Work row!
    let all_hydrated_recent: Vec<&AggregatedWork> = recent_pages
        .iter()
        .flat_map(|p| p.rows.iter().map(|r| unwrap_work(&r.payload)))
        .collect();
    for (actual, exp) in all_hydrated_recent.iter().zip(expected_recent.iter()) {
        assert_eq!(actual.work_id, exp.work_id);
        assert_eq!(actual.title, exp.title);
        assert_eq!(actual.rating100, exp.rating100);
        assert_eq!(actual.latest_import_ms, exp.latest_import_ms);
        assert_eq!(actual.import_day, exp.import_day);
        assert_eq!(actual.has_video, exp.has_video);
        assert_eq!(actual.has_image, exp.has_image);
        assert_eq!(actual.media_count, exp.media_count);
    }

    // Verify `w_cross`: merged into day 2 (`2026-03-11`), 3 logical Artifacts (NOT 4 files, cover excluded!),
    // AND filtering `work.hasVideo == true` preserves ALL 3 members including both images!
    let mut has_video_spec = recent_spec.clone();
    has_video_spec.query.predicate = Some(AppPredicate::Field(FieldPredicate {
        field: "work.hasVideo".into(),
        op: FieldOp::Eq,
        value: Some(json!(true)),
    }));
    let expected_has_video: Vec<OracleAggregatedWork> = expected_recent
        .iter()
        .filter(|w| w.has_video)
        .cloned()
        .collect();
    let hv_ids: Vec<String> = expected_has_video
        .iter()
        .map(|w| w.work_id.clone())
        .collect();
    let hv_paths: Vec<Vec<String>> = expected_has_video
        .iter()
        .map(|w| {
            vec![
                w.import_day
                    .clone()
                    .unwrap_or_else(|| "unknown-date".into()),
            ]
        })
        .collect();
    let hv_pages = verify_forward_and_backward_pages(
        &library,
        &has_video_spec,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &hv_ids,
        &hv_paths,
        "recent_imports(hasVideo)",
    )
    .await;
    let hv_cross = hv_pages
        .iter()
        .flat_map(|p| p.rows.iter().map(|r| unwrap_work(&r.payload)))
        .find(|w| w.work_id == w_cross_id)
        .expect("w_cross must appear in hasVideo");
    assert_eq!(hv_cross.import_day.as_deref(), Some("2026-03-11"));
    assert_eq!(hv_cross.media_count, 3);
    assert_eq!(hv_cross.members.len(), 3);
    assert!(hv_cross.has_image && hv_cross.has_video);
    assert_eq!(hv_cross.members[0].representations.len(), 2);
    assert!(hv_cross.cover.is_some());

    // Subtree-scoped `recent_imports` with explicit display fields `work.authors`, `work.tags`, `work.collection`:
    // MUST prove P0-04 ZERO LEAKAGE of vid-3, Author Secret, Tag Secret, Collection Secret, w_shared_b!
    let mut expected_scoped = oracle_aggregate_works(&oracle_works, Some(&subtree_allowed));
    oracle_sort_recent_imports(&mut expected_scoped);
    let scoped_page = library
        .view_engine()
        .query_spec_with_display_fields(
            &recent_spec,
            ViewQueryRequest {
                scope: subtree_scope.clone(),
                ..Default::default()
            },
            &[
                "work.authors".into(),
                "work.tags".into(),
                "work.collection".into(),
            ],
        )
        .await
        .unwrap();
    let scoped_actual: Vec<&AggregatedWork> = scoped_page
        .rows
        .iter()
        .map(|r| unwrap_work(&r.payload))
        .collect();
    assert_eq!(scoped_actual.len(), expected_scoped.len());
    for (actual, exp) in scoped_actual.iter().zip(expected_scoped.iter()) {
        assert_eq!(actual.work_id, exp.work_id);
        assert_eq!(actual.import_day, exp.import_day);
        assert_eq!(actual.has_video, exp.has_video);
        assert_eq!(actual.media_count, exp.media_count);
        assert_eq!(actual.authors, exp.authors);
        assert_eq!(actual.tags, exp.tags);
        assert_eq!(actual.collection, exp.collection);
    }
    let scoped_cross = scoped_actual
        .iter()
        .find(|w| w.work_id == w_cross_id)
        .unwrap();
    assert!(!scoped_cross.has_video, "out-of-scope video leaked");
    assert_eq!(scoped_cross.import_day.as_deref(), Some("2026-03-10"));
    assert_eq!(scoped_cross.authors, vec!["Author InScope"]);
    assert_eq!(scoped_cross.tags, vec!["Tag InScope"]);
    assert_eq!(
        scoped_cross.collection.as_deref(),
        Some("Collection InScope")
    );
    assert!(!scoped_actual.iter().any(|w| w.work_id == w_shared_b_id));

    // ========================================================================
    // Oracle Parity Check B: `rated` (Present, >= 80 rejecting 79 & 0, Missing, Multi-key)
    // ========================================================================
    let mut expected_rated: Vec<OracleAggregatedWork> = oracle_aggregate_works(&oracle_works, None)
        .into_iter()
        .filter(|w| w.rating100.is_some())
        .collect();
    oracle_sort_rated_default(&mut expected_rated);
    assert!(
        expected_rated.iter().any(|w| w.work_id == w_hist_zero_id),
        "historical 0 must be Present in rated"
    );
    assert!(
        expected_rated.iter().any(|w| w.work_id == w_79_id),
        "79 must be Present in rated"
    );
    assert!(
        !expected_rated.iter().any(|w| w.work_id == w_unrated_id),
        "None must be excluded from rated"
    );
    let rated_ids: Vec<String> = expected_rated.iter().map(|w| w.work_id.clone()).collect();
    let rated_paths: Vec<Vec<String>> = vec![Vec::new(); rated_ids.len()];
    verify_forward_and_backward_pages(
        &library,
        &rated_spec,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &rated_ids,
        &rated_paths,
        "rated(default)",
    )
    .await;

    // 4-star+ (`work.rating100 >= 80`) multi-key: rating100 DESC -> latestImport DESC -> title ASC!
    let mut four_star_spec = rated_spec.clone();
    four_star_spec.query = AppViewQuery {
        predicate: Some(AppPredicate::Field(FieldPredicate {
            field: "work.rating100".into(),
            op: FieldOp::Gte,
            value: Some(json!(80)),
        })),
        groups: Vec::new(),
        orders: vec![
            ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.rating100",
                OrderDirection::Desc,
            ),
            ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.latestImport",
                OrderDirection::Desc,
            ),
            ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.title",
                OrderDirection::Asc,
            ),
        ],
        group_tz: recent_spec.query.group_tz.clone(),
    };
    let mut expected_4star: Vec<OracleAggregatedWork> = oracle_aggregate_works(&oracle_works, None)
        .into_iter()
        .filter(|w| w.rating100.is_some_and(|r| r >= 80))
        .collect();
    oracle_sort_rated_multikey(&mut expected_4star);
    assert!(
        !expected_4star.iter().any(|w| w.work_id == w_79_id),
        "79 MUST NOT round up into >= 80 (4 stars)"
    );
    assert!(!expected_4star.iter().any(|w| w.work_id == w_hist_zero_id));
    let four_ids: Vec<String> = expected_4star.iter().map(|w| w.work_id.clone()).collect();
    let four_paths: Vec<Vec<String>> = vec![Vec::new(); four_ids.len()];
    verify_forward_and_backward_pages(
        &library,
        &four_star_spec,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &four_ids,
        &four_paths,
        "rated(>=80 multikey)",
    )
    .await;

    // Unrated (`Missing`) filter: MUST contain `w_unrated`, MUST exclude `w_hist_zero`!
    let mut unrated_spec = rated_spec.clone();
    unrated_spec.query.predicate = Some(AppPredicate::Field(FieldPredicate {
        field: "work.rating100".into(),
        op: FieldOp::Missing,
        value: None,
    }));
    let mut expected_unrated: Vec<OracleAggregatedWork> =
        oracle_aggregate_works(&oracle_works, None)
            .into_iter()
            .filter(|w| w.rating100.is_none())
            .collect();
    oracle_sort_rated_default(&mut expected_unrated);
    let unrated_ids: Vec<String> = expected_unrated.iter().map(|w| w.work_id.clone()).collect();
    let unrated_paths: Vec<Vec<String>> = vec![Vec::new(); unrated_ids.len()];
    verify_forward_and_backward_pages(
        &library,
        &unrated_spec,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &unrated_ids,
        &unrated_paths,
        "rated(Missing/unrated)",
    )
    .await;

    // ========================================================================
    // Oracle Parity Check C: `similar` (4 tiers, 5 bands, 132-file cluster,
    // persistent BLAKE3 seed, re_randomize, subtree scope, locate_anchor)
    // ========================================================================
    let expected_sim_a =
        oracle_compute_similar(&oracle_clusters, &oracle_works, "seed-alpha", None);
    let sim_a_ids: Vec<String> = expected_sim_a.iter().map(|r| r.row_id.clone()).collect();
    let sim_a_paths: Vec<Vec<String>> = expected_sim_a
        .iter()
        .map(|r| vec![r.tier.clone(), r.savings_band.clone(), r.cluster_id.clone()])
        .collect();
    let sim_a_pages = verify_forward_and_backward_pages(
        &library,
        &similar_spec,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &sim_a_ids,
        &sim_a_paths,
        "similar(seed-alpha)",
    )
    .await;

    // Bit-for-bit verification of every SimilarMemberRow: clarity_rank, valid_member_count,
    // exact 5 bands, exact 4 tiers, multi-Work shared bindings, and contiguous 132-file cluster!
    let all_sim_rows: Vec<&SimilarMemberRow> = sim_a_pages
        .iter()
        .flat_map(|p| p.rows.iter().map(|r| unwrap_similar(&r.payload)))
        .collect();
    for (actual, exp) in all_sim_rows.iter().zip(expected_sim_a.iter()) {
        assert_eq!(actual.cluster.cluster_id, exp.cluster_id);
        assert_eq!(actual.file_id, exp.file_id);
        assert_eq!(actual.cluster.tier, exp.tier);
        assert_eq!(actual.cluster.savings_band, exp.savings_band);
        assert_eq!(actual.clarity_rank, exp.clarity_rank);
        assert_eq!(actual.cluster.valid_member_count, exp.valid_member_count);
        let actual_wids: Vec<String> = actual
            .work_bindings
            .iter()
            .map(|b| b.work_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        assert_eq!(actual_wids, exp.work_ids);
    }

    // Verify 132-file cluster spans 3 consecutive pages cleanly and multi-Work shared file has 2 bindings!
    let big_positions: Vec<usize> = all_sim_rows
        .iter()
        .enumerate()
        .filter(|(_, m)| m.cluster.cluster_id == c_big132_id)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(big_positions.len(), 132);
    assert_eq!(
        *big_positions.last().unwrap() - big_positions[0] + 1,
        132,
        "132-file cluster members must be strictly contiguous with zero interleaving"
    );
    let shared_sim_row = all_sim_rows
        .iter()
        .find(|m| m.file_id == f_shared_id)
        .expect("f_shared in similar");
    assert_eq!(shared_sim_row.work_bindings.len(), 2);

    // Subtree-scoped `similar`: ONLY `scoped_cluster_id` survives, and `f_shared` exposes ONLY `w_shared_a`!
    let expected_sim_scoped = oracle_compute_similar(
        &oracle_clusters,
        &oracle_works,
        "seed-alpha",
        Some(&subtree_allowed),
    );
    assert_eq!(expected_sim_scoped.len(), 2);
    let sim_scoped_ids: Vec<String> = expected_sim_scoped
        .iter()
        .map(|r| r.row_id.clone())
        .collect();
    let sim_scoped_paths: Vec<Vec<String>> = expected_sim_scoped
        .iter()
        .map(|r| vec![r.tier.clone(), r.savings_band.clone(), r.cluster_id.clone()])
        .collect();
    let sim_scoped_pages = verify_forward_and_backward_pages(
        &library,
        &similar_spec,
        subtree_scope.clone(),
        DEFAULT_PAGE_SIZE,
        &sim_scoped_ids,
        &sim_scoped_paths,
        "similar(subtree)",
    )
    .await;
    let scoped_shared_row = sim_scoped_pages[0]
        .rows
        .iter()
        .map(|r| unwrap_similar(&r.payload))
        .find(|m| m.file_id == f_shared_id)
        .unwrap();
    assert_eq!(scoped_shared_row.work_bindings.len(), 1);
    assert_eq!(scoped_shared_row.work_bindings[0].work_id, w_shared_a_id);

    // Explicit `re_randomize`: find seed B inverting the two clusters in `(01-exact, 02-500MB-2GB)`.
    assert_eq!(band_500m_cluster_ids.len(), 2);
    let seed_b = find_inverting_seed(
        &[SIM_TIER_EXACT, SIM_SAVINGS_500MB_2GB],
        &band_500m_cluster_ids[0],
        &band_500m_cluster_ids[1],
        "seed-alpha",
    );
    let mut similar_spec_b = similar_spec.clone();
    for ord in &mut similar_spec_b.query.orders {
        if let OrderKind::Random { seed } = &mut ord.kind {
            *seed = seed_b.clone();
        }
    }
    let expected_sim_b = oracle_compute_similar(&oracle_clusters, &oracle_works, &seed_b, None);
    let sim_b_ids: Vec<String> = expected_sim_b.iter().map(|r| r.row_id.clone()).collect();
    assert_ne!(
        sim_b_ids, sim_a_ids,
        "re_randomize must change cluster order"
    );
    let sim_b_paths: Vec<Vec<String>> = expected_sim_b
        .iter()
        .map(|r| vec![r.tier.clone(), r.savings_band.clone(), r.cluster_id.clone()])
        .collect();
    verify_forward_and_backward_pages(
        &library,
        &similar_spec_b,
        ItemQueryScope::All,
        DEFAULT_PAGE_SIZE,
        &sim_b_ids,
        &sim_b_paths,
        "similar(re_randomized seed_b)",
    )
    .await;

    // Cursor invalidation checks:
    // (a) Seed mismatch -> InvalidArgument
    let stale_seed_cursor = sim_a_pages[0].next_cursor.clone().unwrap();
    let err_seed = library
        .view_engine()
        .query_spec(
            &similar_spec_b,
            ViewQueryRequest {
                scope: ItemQueryScope::All,
                cursor: Some(stale_seed_cursor.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_seed.code, ErrorCode::InvalidArgument);

    // (b) Scope mismatch -> InvalidArgument
    let err_scope = library
        .view_engine()
        .query_spec(
            &similar_spec,
            ViewQueryRequest {
                scope: subtree_scope.clone(),
                cursor: Some(stale_seed_cursor),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_scope.code, ErrorCode::InvalidArgument);

    // `locate_anchor`: exact hit on row #95 inside the 132-file cluster!
    let anchor_row_pos = big_positions[95];
    let anchor_row_id = sim_a_ids[anchor_row_pos].clone();
    let anchored_page = library
        .view_engine()
        .locate_anchor(
            &similar_spec,
            ItemQueryScope::All,
            ViewAnchor {
                row_id: anchor_row_id.clone(),
                last_known_keys: None,
            },
            DEFAULT_PAGE_SIZE,
        )
        .await
        .unwrap();
    assert_eq!(anchored_page.anchor_exact, Some(true));
    let aidx = anchored_page.anchor_index.unwrap();
    assert_eq!(anchored_page.rows[aidx].row_id, anchor_row_id);

    // `locate_anchor` fallback when target row is filtered out (`anchor_exact == Some(false)`):
    let fallback_page = library
        .view_engine()
        .locate_anchor(
            &four_star_spec,
            ItemQueryScope::All,
            ViewAnchor {
                row_id: w_79_id.clone(),
                last_known_keys: Some(recent_pages[0].rows[0].sort_keys.clone()),
            },
            DEFAULT_PAGE_SIZE,
        )
        .await
        .unwrap();
    assert_eq!(fallback_page.anchor_exact, Some(false));
    assert!(fallback_page.anchor_index.is_some());

    // (c) Version invalidation + explicit star rating & Clear semantics (`for_stars(5)` & `clear_rating100`):
    let old_recent_cursor = recent_pages[0].next_cursor.clone().unwrap();
    library
        .catalog()
        .patch_work_metadata(
            &w_unrated_id,
            &WorkMetadataPatch::for_stars(5).unwrap(),
            None,
            None,
        )
        .await
        .unwrap();
    let err_ver = library
        .view_engine()
        .query_spec(
            &recent_spec,
            ViewQueryRequest {
                scope: ItemQueryScope::All,
                cursor: Some(old_recent_cursor),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_ver.code, ErrorCode::Aborted);

    // Clear rating back to None via `WorkMetadataPatch::for_stars(0)` -> deletes property!
    library
        .catalog()
        .patch_work_metadata(
            &w_unrated_id,
            &WorkMetadataPatch::for_stars(0).unwrap(),
            None,
            None,
        )
        .await
        .unwrap();
    let cleared_raw = library.get(w_unrated_id.clone()).await.unwrap();
    assert!(!cleared_raw.properties.contains_key(RATING100));

    // ========================================================================
    // Oracle Parity Check D: `Catalog::search` & `CatalogSearch/Readiness`
    // ========================================================================
    library.catalog().rebuild_search().await.unwrap();
    let readiness = library.catalog().search_readiness().await.unwrap();
    assert!(readiness.index_caught_up);
    assert!(readiness.is_fully_ready());

    for (label, query_text) in [
        ("original", "重庆夜景"),
        ("pinyin", "chongqing"),
        ("initials", "cqyj"),
        ("identifier", "EX991"),
    ] {
        let spage = library
            .catalog()
            .search(SearchRequest {
                text: query_text.into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 20,
            })
            .await
            .unwrap();
        assert!(
            spage.hits.iter().any(|h| h.item_id == w_100_id),
            "Catalog::search({label}: `{query_text}`) failed to hit w_100"
        );
        let hit = spage.hits.iter().find(|h| h.item_id == w_100_id).unwrap();
        assert_eq!(hit.kind, SearchKind::Work);
        let resolved = library
            .catalog()
            .resolve_search_hit(hit, Some(&spage.version))
            .await
            .unwrap();
        match resolved {
            ResolvedSearchHit::Work {
                work_id,
                rating100,
                members,
                ..
            } => {
                assert_eq!(work_id, w_100_id);
                assert_eq!(rating100, Some(100));
                assert_eq!(members.len(), 1);
            }
            other => panic!("expected ResolvedSearchHit::Work, got {other:?}"),
        }
    }

    // ========================================================================
    // Oracle Parity Check E: Store-Side `ViewQueryClient` + Incremental
    // `Library::changes()` Projections (Post-Rating Refilter, Concurrent
    // Imports During Multi-Page Scrolling, G03 `similar` Grouping, Persisted
    // `ViewStore` Re-Randomize + Fresh Reload, Unified First-Member Order,
    // and M02 Dry-Run Subroot Validation)
    // ========================================================================
    Box::pin(async {
        const {
            assert!(
                DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS >= 2_000_000,
                "default compact index cache budget must exceed 200k scale (>= 2,000,000)"
            );
        }

        let node = ConnectedViewNode::connect(owner.clone(), "e02-oracle");
        let vq = ViewQueryClient::new(node.client.clone(), "e02-oracle");
        assert!(node.service.cache_stats().max_total_rows >= 2_000_000);

        // 1) Initial store-side RPC parity for `recent_imports`, `four_star`, and `similar`.
        let mut expected_recent_rpc = oracle_aggregate_works(&oracle_works, None);
        oracle_sort_recent_imports(&mut expected_recent_rpc);
        let r_ids: Vec<String> = expected_recent_rpc.iter().map(|w| w.work_id.clone()).collect();
        let r_paths: Vec<Vec<String>> = expected_recent_rpc
            .iter()
            .map(|w| vec![w.import_day.clone().unwrap_or_else(|| "unknown-date".into())])
            .collect();
        let rpc_recent_pages = verify_forward_and_backward_pages_via_client(
            &vq,
            &recent_spec,
            ItemQueryScope::All,
            DEFAULT_PAGE_SIZE,
            &r_ids,
            &r_paths,
            "rpc recent_imports",
        )
        .await;
        let _ = verify_forward_and_backward_pages_via_client(
            &vq,
            &four_star_spec,
            ItemQueryScope::All,
            DEFAULT_PAGE_SIZE,
            &four_ids,
            &four_paths,
            "rpc rated(>=80)",
        )
        .await;
        let _ = verify_forward_and_backward_pages_via_client(
            &vq,
            &similar_spec,
            ItemQueryScope::All,
            DEFAULT_PAGE_SIZE,
            &sim_a_ids,
            &sim_a_paths,
            "rpc similar(seed-alpha)",
        )
        .await;
        let stats_baseline = node.service.projection_stats();
        assert_eq!(
            stats_baseline.full_builds, 2,
            "1 Works cold build + 1 Similar cold build (four_star reuses warm Work projection)"
        );
        assert!(node.service.cache_stats().hits >= 2);

        // 2) G03: `similar` grouped by `work.title` & `work.rating100` resolves real Work metadata (NEVER "unknown")!
        let sim_by_title_spec = ViewSpec {
            version: VIEW_SPEC_VERSION,
            name: "Similar By Work Title".into(),
            source: ViewSource::Similar,
            query: AppViewQuery {
                predicate: None,
                groups: vec!["work.title".into()],
                orders: vec![
                    ScopedOrder::field(std::iter::empty::<&str>(), "work.title", OrderDirection::Asc),
                    ScopedOrder::field(["work.title"], "clarityScore", OrderDirection::Desc),
                ],
                group_tz: None,
            },
            presentation: ViewPresentation {
                layout: ViewLayout::List,
                fields: vec![ViewFieldDisplay::new("work.title", FieldFormat::Text)],
                inspector: Vec::new(),
            },
            actions: Vec::new(),
            mount: None,
        };
        let sim_title_page = vq
            .query_view_page(&sim_by_title_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        assert!(!sim_title_page.rows.is_empty());
        assert!(
            sim_title_page
                .rows
                .iter()
                .all(|r| r.group_path.len() == 1 && r.group_path[0] != "unknown" && !r.group_path[0].is_empty()),
            "G03 similar work.title grouping must resolve real Work titles, never \"unknown\""
        );
        let sim_by_rating_spec = ViewSpec {
            version: VIEW_SPEC_VERSION,
            name: "Similar By Work Rating".into(),
            source: ViewSource::Similar,
            query: AppViewQuery {
                predicate: None,
                groups: vec!["work.rating100".into()],
                orders: vec![
                    ScopedOrder::field(
                        std::iter::empty::<&str>(),
                        "work.rating100",
                        OrderDirection::Desc,
                    ),
                    ScopedOrder::field(["work.rating100"], "clarityScore", OrderDirection::Desc),
                ],
                group_tz: None,
            },
            presentation: ViewPresentation {
                layout: ViewLayout::List,
                fields: vec![ViewFieldDisplay::new("work.rating100", FieldFormat::Rating)],
                inspector: Vec::new(),
            },
            actions: Vec::new(),
            mount: None,
        };
        let sim_rating_page = vq
            .query_view_page(&sim_by_rating_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        assert!(!sim_rating_page.rows.is_empty());
        assert!(
            sim_rating_page
                .rows
                .iter()
                .all(|r| r.group_path.len() == 1 && r.group_path[0] != "unknown"),
            "G03 similar work.rating100 grouping must resolve real rating buckets, never \"unknown\""
        );
        assert_eq!(sim_rating_page.rows[0].group_path[0], "100");
        assert_eq!(
            node.service.projection_stats().full_builds,
            stats_baseline.full_builds,
            "G03 similar views on same version must reuse warm projection"
        );

        // 3) Post-rating refilter via store-side `ViewQueryClient` updates incrementally (ZERO full rebuild!).
        library
            .catalog()
            .patch_work_metadata(&w_79_id, &WorkMetadataPatch::for_stars(4).unwrap(), None, None)
            .await
            .unwrap();
        library
            .catalog()
            .patch_work_metadata(
                &w_unrated_id,
                &WorkMetadataPatch::for_stars(5).unwrap(),
                None,
                None,
            )
            .await
            .unwrap();
        for w in &mut oracle_works {
            if w.work_id == w_79_id {
                w.rating100 = Some(80);
            } else if w.work_id == w_unrated_id {
                w.rating100 = Some(100);
            }
        }
        let mut expected_4star_after: Vec<OracleAggregatedWork> =
            oracle_aggregate_works(&oracle_works, None)
                .into_iter()
                .filter(|w| w.rating100.is_some_and(|r| r >= 80))
                .collect();
        oracle_sort_rated_multikey(&mut expected_4star_after);
        assert!(expected_4star_after.iter().any(|w| w.work_id == w_79_id));
        assert!(expected_4star_after.iter().any(|w| w.work_id == w_unrated_id));
        let four_after_ids: Vec<String> = expected_4star_after
            .iter()
            .map(|w| w.work_id.clone())
            .collect();
        let four_after_paths: Vec<Vec<String>> = vec![Vec::new(); four_after_ids.len()];
        let _ = verify_forward_and_backward_pages_via_client(
            &vq,
            &four_star_spec,
            ItemQueryScope::All,
            DEFAULT_PAGE_SIZE,
            &four_after_ids,
            &four_after_paths,
            "rpc rated(>=80) post-rating incremental",
        )
        .await;
        let stats_after_rate = node.service.projection_stats();
        assert_eq!(
            stats_after_rate.full_builds, stats_baseline.full_builds,
            "post-rating refilter MUST NOT trigger a full cold rebuild"
        );
        assert!(
            stats_after_rate.incremental_updates > stats_baseline.incremental_updates,
            "post-rating refilter must advance incremental_updates"
        );

        // 4) Concurrent imports during multi-page scrolling:
        //    stale cursor aborts cleanly -> `locate_view_anchor` relocates -> incremental update
        //    achieves 100% Oracle parity with ZERO full cold rebuild!
        let stale_mid_scroll_cursor = rpc_recent_pages[0].next_cursor.clone().unwrap();
        let prev_page1_rows: Vec<String> = rpc_recent_pages[0]
            .rows
            .iter()
            .map(|r| r.row_id.clone())
            .collect();
        let scroll_anchor_id = prev_page1_rows.last().unwrap().clone();
        for idx in 0..3i64 {
            let (ow_new, _, _) = seed_work(
                &library,
                &format!("Concurrent Imported Work {idx}"),
                Some(100),
                None,
                vec![ArtifactSeed {
                    title: "ci",
                    media_kind: "image",
                    media_mime: "image/jpeg",
                    media_role: "primary",
                    page_ordinal: 1,
                    latest_import_ms: Some(shanghai_ms(2026, 3, 12, 9, idx, 0)),
                    first_import_ms: None,
                    reps: vec![("ci.jpg", "original", true, 3200)],
                }],
            )
            .await;
            oracle_works.push(ow_new);
        }
        assert_eq!(
            vq.query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: Some(stale_mid_scroll_cursor),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap_err()
            .code,
            ErrorCode::Aborted,
            "cursor from before concurrent import MUST abort cleanly"
        );
        // Relocating the previous page 1's last row (index 63 -> shifted to index 66 -> anchor_idx=2
        // on page 2!) MUST consume all rows strictly after `anchor_idx` on `relocated` before
        // advancing with `relocated.next_cursor`, yielding ZERO skipped or duplicate rows!
        let relocated = vq
            .locate_view_anchor(
                &recent_spec,
                ItemQueryScope::All,
                ViewAnchor {
                    row_id: scroll_anchor_id.clone(),
                    last_known_keys: None,
                },
                DEFAULT_PAGE_SIZE,
                &[],
            )
            .await
            .unwrap();
        assert_eq!(relocated.anchor_exact, Some(true));
        let reloc_idx = relocated.anchor_index.unwrap();
        assert_eq!(relocated.rows[reloc_idx].row_id, scroll_anchor_id);
        let reloc_tail: Vec<String> = relocated.rows[reloc_idx + 1..]
            .iter()
            .map(|r| r.row_id.clone())
            .collect();
        assert!(
            !reloc_tail.is_empty(),
            "shifting page 1's last row into page 2 must leave non-empty tail rows to consume"
        );
        let mut continuous_ids = prev_page1_rows.clone();
        continuous_ids.extend(reloc_tail);
        let mut cont_cur = relocated.next_cursor.clone();
        while let Some(tok) = cont_cur {
            let p = vq
                .query_view_page(
                    &recent_spec,
                    ViewQueryRequest {
                        cursor: Some(tok),
                        ..Default::default()
                    },
                    &[],
                )
                .await
                .unwrap();
            continuous_ids.extend(p.rows.into_iter().map(|r| r.row_id));
            cont_cur = p.next_cursor;
        }
        let mut expected_recent_after_import = oracle_aggregate_works(&oracle_works, None);
        oracle_sort_recent_imports(&mut expected_recent_after_import);
        let r_after_ids: Vec<String> = expected_recent_after_import
            .iter()
            .map(|w| w.work_id.clone())
            .collect();
        assert_eq!(
            continuous_ids,
            &r_after_ids[3..],
            "consuming relocated tail + next_cursor must yield 100% contiguous post-import rows with ZERO skipped/duplicate rows"
        );
        let r_after_paths: Vec<Vec<String>> = expected_recent_after_import
            .iter()
            .map(|w| vec![w.import_day.clone().unwrap_or_else(|| "unknown-date".into())])
            .collect();
        let _ = verify_forward_and_backward_pages_via_client(
            &vq,
            &recent_spec,
            ItemQueryScope::All,
            DEFAULT_PAGE_SIZE,
            &r_after_ids,
            &r_after_paths,
            "rpc recent_imports post-concurrent-import",
        )
        .await;
        let stats_after_import = node.service.projection_stats();
        assert_eq!(
            stats_after_import.full_builds, stats_baseline.full_builds,
            "concurrent imports MUST update incrementally without triggering full cold rebuild"
        );
        assert!(stats_after_import.incremental_updates > stats_after_rate.incremental_updates);

        // 5) Unified Work first-member ordering: Work with 2 images, NO `page_ordinal`, and
        //    import timestamps inverted relative to Artifact IDs -> `ViewQueryClient::resolve_work_members`
        //    and `Catalog::resolve_search_hit` MUST pick the exact same first member!
        let ts_early = shanghai_ms(2026, 3, 1, 8, 0, 0);
        let ts_late = shanghai_ms(2026, 3, 2, 8, 0, 0);
        let uni_res = library
            .apply(
                new_id(),
                None,
                vec![
                    ItemMutation::Create {
                        temp_id: "w_uni".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                        title: "UnifiedFirstMemberOrderWork".into(),
                        properties: [(SOURCE_PROVIDER.into(), "e02-unified".into())].into(),
                        file: None,
                    },
                    // First created (smaller UUIDv7) has LATER timestamp -> must sort SECOND!
                    ItemMutation::Create {
                        temp_id: "a_late".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                        title: "late-img".into(),
                        properties: [
                            (MEDIA_KIND.into(), "image".into()),
                            (MEDIA_MIME.into(), "image/jpeg".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                            (TimeField::LatestImport.property().into(), ts_late.into()),
                        ]
                        .into(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "f_late".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: "late.jpg".into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: blake3::hash(b"uni-late").to_hex().to_string(),
                            size: 1200,
                            media_type: "image/jpeg".into(),
                        }),
                    },
                    // Second created (larger UUIDv7) has EARLIER timestamp -> must sort FIRST!
                    ItemMutation::Create {
                        temp_id: "a_early".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                        title: "early-img".into(),
                        properties: [
                            (MEDIA_KIND.into(), "image".into()),
                            (MEDIA_MIME.into(), "image/jpeg".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                            (TimeField::LatestImport.property().into(), ts_early.into()),
                        ]
                        .into(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "f_early".into(),
                        kind: ItemContentKind::File,
                        types: vec![FILE_TYPE.into()],
                        title: "early.jpg".into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: blake3::hash(b"uni-early").to_hex().to_string(),
                            size: 1100,
                            media_type: "image/jpeg".into(),
                        }),
                    },
                    ItemMutation::Link {
                        temp_id: "wa1".into(),
                        parent: ItemRef::Temp("w_uni".into()),
                        child: ItemRef::Temp("a_late".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "af1".into(),
                        parent: ItemRef::Temp("a_late".into()),
                        child: ItemRef::Temp("f_late".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [
                            (CONFIRMED_PROPERTY.into(), true.into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "wa2".into(),
                        parent: ItemRef::Temp("w_uni".into()),
                        child: ItemRef::Temp("a_early".into()),
                        relation: WORK_ARTIFACT_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                        order: ItemOrderTarget::End,
                    },
                    ItemMutation::Link {
                        temp_id: "af2".into(),
                        parent: ItemRef::Temp("a_early".into()),
                        child: ItemRef::Temp("f_early".into()),
                        relation: ARTIFACT_FILE_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: [
                            (CONFIRMED_PROPERTY.into(), true.into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        let w_uni_id = uni_res.created_items["w_uni"].clone();
        let a_early_id = uni_res.created_items["a_early"].clone();
        let f_early_id = uni_res.created_items["f_early"].clone();

        library.catalog().rebuild_search().await.unwrap();
        let uni_resolved_rpc = vq
            .resolve_work_members(w_uni_id.clone(), ItemQueryScope::All, None, None)
            .await
            .unwrap();
        assert_eq!(uni_resolved_rpc.members.len(), 2);
        assert_eq!(uni_resolved_rpc.members[0].artifact_id, a_early_id);
        assert_eq!(
            uni_resolved_rpc.members[0].primary_representation.file_id,
            f_early_id
        );

        let uni_search = library
            .catalog()
            .search(SearchRequest {
                text: "UnifiedFirstMemberOrderWork".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 10,
            })
            .await
            .unwrap();
        let uni_hit = uni_search
            .hits
            .iter()
            .find(|h| h.item_id == w_uni_id)
            .expect("UnifiedFirstMemberOrderWork hit");
        match library
            .catalog()
            .resolve_search_hit(uni_hit, Some(&uni_search.version))
            .await
            .unwrap()
        {
            ResolvedSearchHit::Work { members, .. } => {
                assert_eq!(members.len(), 2);
                assert_eq!(
                    members[0].artifact_id,
                    uni_resolved_rpc.members[0].artifact_id,
                    "search resolution and view engine MUST agree on first member"
                );
                assert_eq!(
                    members[0].file_id,
                    uni_resolved_rpc.members[0].primary_representation.file_id
                );
            }
            other => panic!("expected ResolvedSearchHit::Work, got {other:?}"),
        }

        // 6) M02 Dry-run subroot validation: nonexistent subroot MUST fail closed with NotFound & ZERO writes!
        let m02_qref = QueryRef {
            id: "trove:m02:dryrun".into(),
            version: 1,
        };
        let m02_reg = QueryRegistry::new(vec![QuerySpec {
            identity: m02_qref.clone(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::from(ItemFilter {
                types: vec![WORK_TYPE.into()],
                properties: Vec::new(),
            })
            .into(),
            result_unit: ResultUnit::Work,
        }])
        .unwrap();
        let m02_matching: CompiledQuery = m02_reg.compile(&m02_qref).unwrap();
        let m02_mount = ViewMountSpec {
            definition: ViewDefinition {
                identity: ViewRef {
                    id: "trove:m02:mount".into(),
                    version: 1,
                },
                query: m02_qref,
                unit: DateUnitSelector::Identity,
                dates: DatePolicy {
                    fields: vec![presets::field(
                        TimeField::Published,
                        DateSourceSelector::Unit,
                    )],
                    reduce: DateSourceReduce::Earliest,
                    group_tz: DateTimeZone::Named { name: "UTC".into() },
                },
                minimum_date: None,
                order: vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
                providers: Vec::new(),
                tree: Node {
                    id: "m02:works".into(),
                    operation: Operation::Members {
                        name: NameTemplate {
                            tokens: vec![NameToken::Title],
                            separator: " ".into(),
                        },
                        open: MemberOpen::Directory {
                            next: Box::new(Node {
                                id: "m02:empty".into(),
                                operation: Operation::Members {
                                    name: NameTemplate {
                                        tokens: vec![NameToken::Title],
                                        separator: " ".into(),
                                    },
                                    open: MemberOpen::File,
                                },
                            }),
                        },
                    },
                },
            },
            matching: m02_matching,
            subroot: vec!["nonexistent-subroot".into()],
            publish: true,
        };
        let state_before_m02 = library.state().await.unwrap();
        let m02_err = library
            .view_store()
            .validate_mount_subroot(&m02_mount, &m02_mount.subroot)
            .await
            .unwrap_err();
        assert_eq!(m02_err.code, ErrorCode::NotFound);
        assert_eq!(
            library.state().await.unwrap().change_head,
            state_before_m02.change_head,
            "M02 dry-run subroot validation must perform ZERO writes"
        );

        // 7) Persisted `ViewStore` re-randomize seed save + fresh reload (`G02`/`E05`)!
        let saved_sim_id = library
            .view_store()
            .create(new_id(), None, similar_spec.clone(), true)
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();
        // Collect ALL pages of saved similar view BEFORE re-randomization so we verify the
        // actual `02-500MB-2GB` randomized band (beyond the leading 132-row `01-2GB+` cluster)!
        let collect_all_saved_sim_via_client = |client: &ViewQueryClient, view_id: &str| {
            let client = client.clone();
            let view_id = view_id.to_owned();
            async move {
                let mut rows = Vec::new();
                let mut cursor: Option<String> = None;
                loop {
                    let p = client
                        .query_saved_view_page(
                            view_id.clone(),
                            ViewQueryRequest {
                                cursor,
                                ..Default::default()
                            },
                            &[],
                        )
                        .await
                        .unwrap();
                    rows.extend(p.rows);
                    if !p.has_more {
                        break;
                    }
                    cursor = p.next_cursor;
                }
                rows
            }
        };
        let extract_band_clusters = |rows: &[trove_core::library::views::ViewResultRow]| -> Vec<String> {
            let mut out = Vec::new();
            for r in rows {
                if r.group_path.first().map(String::as_str) == Some(SIM_TIER_EXACT)
                    && r.group_path.get(1).map(String::as_str) == Some(SIM_SAVINGS_500MB_2GB)
                    && let Some(cid) = r.group_path.get(2)
                    && out.last() != Some(cid)
                {
                    out.push(cid.clone());
                }
            }
            out
        };
        let before_saved_rows = collect_all_saved_sim_via_client(&vq, &saved_sim_id).await;
        let before_saved_ids: Vec<String> =
            before_saved_rows.iter().map(|r| r.row_id.clone()).collect();
        assert_eq!(before_saved_ids, sim_a_ids);
        let before_band_clusters = extract_band_clusters(&before_saved_rows);
        assert_eq!(before_band_clusters.len(), 2);

        let mut saved_sim_rec = library.view_store().get(saved_sim_id.clone()).await.unwrap();
        for ord in &mut saved_sim_rec.spec.query.orders {
            if let OrderKind::Random { seed } = &mut ord.kind {
                *seed = seed_b.clone();
            }
        }
        let ver_before_rerand = library.state().await.unwrap().applied_version;
        library
            .view_store()
            .replace(new_id(), Some(ver_before_rerand), saved_sim_rec)
            .await
            .unwrap();
        let after_saved_rows = collect_all_saved_sim_via_client(&vq, &saved_sim_id).await;
        let actual_saved_ids: Vec<String> =
            after_saved_rows.iter().map(|r| r.row_id.clone()).collect();
        assert_eq!(
            actual_saved_ids, sim_b_ids,
            "ALL pages of persisted re-randomized similar view must match seed_b Oracle"
        );
        let after_band_clusters = extract_band_clusters(&after_saved_rows);
        assert_eq!(after_band_clusters.len(), 2);
        assert_ne!(
            after_band_clusters, before_band_clusters,
            "persisted re-randomize MUST actually change cluster ordering in 02-500MB-2GB band"
        );
        assert_eq!(
            node.service.projection_stats().full_builds,
            stats_baseline.full_builds,
            "persisted re-randomize MUST NOT trigger full Similar cluster rebuild"
        );

        node.close().await;
        // Fresh `Library` reload from the same `Owner` (and reopened `Owner` below) preserves `seed_b`!
        let reloaded_rec = library.view_store().get(saved_sim_id.clone()).await.unwrap();
        assert!(
            reloaded_rec
                .spec
                .query
                .orders
                .iter()
                .any(|o| matches!(&o.kind, OrderKind::Random { seed } if seed == &seed_b)),
            "reloaded persisted ViewRecord must preserve new re-randomized seed"
        );
    })
    .await;

    owner.close().await.unwrap();
    // Reopen fresh `Owner::open_existing` to prove persisted `ViewStore` re-randomize survives restart!
    let reopened_url = format!("sqlite:{}", dir.path().join("e02-oracle.sqlite").display());
    let reopened_owner = Owner::open_existing(&reopened_url).await.unwrap();
    let reopened_lib = Library::local(reopened_owner.clone(), "e02-oracle");
    let listed = reopened_lib
        .view_store()
        .list(String::new(), 32)
        .await
        .unwrap();
    let persisted_sim = listed
        .entries
        .iter()
        .find(|v| matches!(v.spec.source, ViewSource::Similar))
        .expect("persisted similar view must survive Owner restart");
    assert!(
        persisted_sim
            .spec
            .query
            .orders
            .iter()
            .any(|o| matches!(&o.kind, OrderKind::Random { seed } if seed == &seed_b))
    );
    let mut restarted_rows = Vec::new();
    let mut r_cur: Option<String> = None;
    loop {
        let p = reopened_lib
            .view_engine()
            .query_view(
                persisted_sim.item_id.clone(),
                ViewQueryRequest {
                    cursor: r_cur,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        restarted_rows.extend(p.rows);
        if !p.has_more {
            break;
        }
        r_cur = p.next_cursor;
    }
    let restarted_ids: Vec<String> = restarted_rows.iter().map(|r| r.row_id.clone()).collect();
    assert_eq!(
        restarted_ids, sim_b_ids,
        "ALL pages after fresh Owner restart must match persisted seed_b Oracle"
    );
    assert_ne!(
        restarted_ids, sim_a_ids,
        "restarted similar view must remain inverted relative to original seed-alpha"
    );
    reopened_owner.close().await.unwrap();
}

// ============================================================================
// TEST 2: E05 1,000,000-Item Isolated Scale & Oracle Benchmark (`#[ignore]`)
// ============================================================================

struct ScaleWorkMeta {
    work_id: String,
    title: String,
    rating100: Option<i64>,
    latest_import_ms: Option<i64>,
    import_day: Option<String>,
    has_video: bool,
}

struct ScaleClusterMeta {
    cluster_id: String,
    tier: &'static str,
    savings_band: &'static str,
    savings_band_order: i64,
    tier_order: i64,
    /// Full ordered member list for exact Oracle parity verification.
    expected_ordered_file_ids: Vec<String>,
}

fn ensure_name_id(
    tx: &rusqlite::Transaction<'_>,
    space_id: i64,
    name: &str,
) -> rusqlite::Result<i64> {
    if let Ok(id) = tx.query_row(
        "SELECT name_id FROM weft_item_name WHERE space_id = ?1 AND name = ?2",
        rusqlite::params![space_id, name],
        |row| row.get::<_, i64>(0),
    ) {
        return Ok(id);
    }
    tx.execute(
        "INSERT INTO weft_item_name (space_id, name) VALUES (?1, ?2)",
        rusqlite::params![space_id, name],
    )?;
    Ok(tx.last_insert_rowid())
}

fn shuffle_key_for(uuid_bytes: &[u8; 16]) -> i64 {
    let h = blake3::hash(uuid_bytes);
    let mut b = [0u8; 8];
    b.copy_from_slice(&h.as_bytes()[..8]);
    i64::from_le_bytes(b)
}

fn canonical_types_json(types: &[&str]) -> String {
    let canonical: BTreeSet<&str> = types.iter().copied().collect();
    serde_json::to_string(&canonical).unwrap()
}

#[test]
#[ignore = "1M-item isolated SQLite scale & oracle benchmark; run explicitly in --release -- --ignored --nocapture"]
fn e05_scale_benchmark_1m_items() {
    run_async_on_large_stack(4, e05_scale_benchmark_1m_items_inner);
}

async fn e05_scale_benchmark_1m_items_inner() {
    const TARGET_TOTAL_ITEMS: usize = 1_000_000;
    const NUM_WORKS: usize = 50_000;
    const NUM_CRDT_WORKS: usize = 20;
    const NUM_BULK_WORKS: usize = NUM_WORKS - NUM_CRDT_WORKS; // 49,980
    const NUM_CLUSTERS: usize = 10_200;
    const SAME_BAND_CLUSTERS: usize = 5_200;
    const BIG_CLUSTER_FILES: usize = 132;
    const SIMILAR_FILES: usize = BIG_CLUSTER_FILES + (NUM_CLUSTERS - 1) * 2; // 20,530
    const NUM_ARTIFACTS: usize = 100_000;
    const NUM_BULK_ARTIFACTS: usize = NUM_ARTIFACTS - NUM_CRDT_WORKS * 2; // 99,960
    const NUM_FILES: usize = 800_000;
    const NUM_BULK_FILES: usize = NUM_FILES - NUM_CRDT_WORKS * 2; // 799,960
    const NUM_DIRS: usize = 1_000;
    const BENCH_ROUNDS: usize = 100; // ceil(0.95 * 100) = 95th ascending sample (README §12)
    const INCREMENTAL_ROUNDS: usize = 20;
    const WORKSPACE: &str = "e05-scale-1m";

    // RAII tempdir guarantees unconditional cleanup of the 1M-item SQLite DB even on panic!
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("scale_1m.sqlite");
    let url = format!("sqlite:{}", db_path.display());

    let sim_seed_1 = "e05-seed-0001";
    let builtin = presets::app_builtin_views_with_refs(&Default::default(), sim_seed_1.into());
    let recent_spec = builtin
        .iter()
        .find(|p| p.id == "recent_imports")
        .unwrap()
        .spec
        .clone();
    let rated_spec = builtin
        .iter()
        .find(|p| p.id == "rated")
        .unwrap()
        .spec
        .clone();
    let similar_spec = builtin
        .iter()
        .find(|p| p.id == "similar")
        .unwrap()
        .spec
        .clone();

    let base_day_ms = shanghai_ms(2025, 1, 1, 9, 0, 0);
    let rating_palette: [Option<i64>; 10] = [
        None,
        None,
        None,
        None,
        None,
        Some(0),
        Some(40),
        Some(79),
        Some(80),
        Some(100),
    ];

    // 1) Bootstrap real Weft + Trove Catalog + ViewStore + Search schema cleanly via Owner,
    //    seeding 20 genuine Loro CRDT Works (+ 40 Artifacts + 40 Files) and 1 persisted `similar`
    //    `trove:view` so live incremental rating/import/re-randomize CRDT mutations work cleanly!
    let seed_start = Instant::now();
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    provision_search_index(&store).await.unwrap();
    store.close().await.unwrap();

    let mut crdt_works_meta: Vec<ScaleWorkMeta> = Vec::with_capacity(NUM_CRDT_WORKS);
    let mut crdt_rated_template_uuid = Uuid::nil();
    let saved_similar_id: String;
    let base_item_count: usize;
    let base_edge_count: usize;
    {
        let init_owner = Owner::open_existing(&url).await.unwrap();
        let init_lib = Library::local(init_owner.clone(), WORKSPACE);
        init_lib.catalog().initialize().await.unwrap();
        init_lib.view_store().initialize().await.unwrap();

        saved_similar_id = init_lib
            .view_store()
            .create(new_id(), None, similar_spec.clone(), true)
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();

        for idx in 0..NUM_CRDT_WORKS {
            let w_global = NUM_BULK_WORKS + idx;
            let rating = rating_palette[w_global % rating_palette.len()];
            let title = format!("Scale Work {w_global:05}");
            let day_offset_1 = (w_global % 360) as i64;
            let day_offset_2 = day_offset_1 + 1;
            let sec_offset = ((w_global % 86_000) as i64) * 1000;
            let ts1 = base_day_ms + day_offset_1 * DAY_MS + sec_offset + 1000;
            let ts2 = base_day_ms + day_offset_2 * DAY_MS + sec_offset + 2000;
            let is_video_2 = w_global.is_multiple_of(4);
            let mut work_props: ItemProperties =
                [(SOURCE_PROVIDER.into(), "scale-bench".into())].into();
            if let Some(r) = rating {
                work_props.insert(RATING100.into(), r.into());
            }
            let res = init_lib
                .apply(
                    new_id(),
                    None,
                    vec![
                        ItemMutation::Create {
                            temp_id: "w".into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                            title: title.clone(),
                            properties: work_props,
                            file: None,
                        },
                        ItemMutation::Create {
                            temp_id: "a1".into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                            title: format!("CRDT Art {idx}-1"),
                            properties: [
                                (MEDIA_KIND.into(), "image".into()),
                                (MEDIA_MIME.into(), "image/jpeg".into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                                (PAGE_ORDINAL.into(), 1.into()),
                                (TimeField::LatestImport.property().into(), ts1.into()),
                            ]
                            .into(),
                            file: None,
                        },
                        ItemMutation::Create {
                            temp_id: "f1".into(),
                            kind: ItemContentKind::File,
                            types: vec![FILE_TYPE.into()],
                            title: format!("crdt-{idx}-1.jpg"),
                            properties: Default::default(),
                            file: Some(ItemFile {
                                hash: blake3::hash(format!("crdt-f1:{idx}").as_bytes())
                                    .to_hex()
                                    .to_string(),
                                size: 2 * MIB,
                                media_type: "image/jpeg".into(),
                            }),
                        },
                        ItemMutation::Create {
                            temp_id: "a2".into(),
                            kind: ItemContentKind::Metadata,
                            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                            title: format!("CRDT Art {idx}-2"),
                            properties: [
                                (
                                    MEDIA_KIND.into(),
                                    if is_video_2 { "video" } else { "image" }.into(),
                                ),
                                (
                                    MEDIA_MIME.into(),
                                    if is_video_2 {
                                        "video/mp4"
                                    } else {
                                        "image/jpeg"
                                    }
                                    .into(),
                                ),
                                (MEDIA_ROLE.into(), "primary".into()),
                                (PAGE_ORDINAL.into(), 2.into()),
                                (TimeField::LatestImport.property().into(), ts2.into()),
                            ]
                            .into(),
                            file: None,
                        },
                        ItemMutation::Create {
                            temp_id: "f2".into(),
                            kind: ItemContentKind::File,
                            types: vec![FILE_TYPE.into()],
                            title: format!("crdt-{idx}-2.bin"),
                            properties: Default::default(),
                            file: Some(ItemFile {
                                hash: blake3::hash(format!("crdt-f2:{idx}").as_bytes())
                                    .to_hex()
                                    .to_string(),
                                size: 3 * MIB,
                                media_type: if is_video_2 {
                                    "video/mp4"
                                } else {
                                    "image/jpeg"
                                }
                                .into(),
                            }),
                        },
                        ItemMutation::Link {
                            temp_id: "wa1".into(),
                            parent: ItemRef::Temp("w".into()),
                            child: ItemRef::Temp("a1".into()),
                            relation: WORK_ARTIFACT_RELATION.into(),
                            types: Vec::new(),
                            name: String::new(),
                            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                            order: ItemOrderTarget::End,
                        },
                        ItemMutation::Link {
                            temp_id: "af1".into(),
                            parent: ItemRef::Temp("a1".into()),
                            child: ItemRef::Temp("f1".into()),
                            relation: ARTIFACT_FILE_RELATION.into(),
                            types: Vec::new(),
                            name: String::new(),
                            properties: [
                                (CONFIRMED_PROPERTY.into(), true.into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                                (IS_PREFERRED.into(), true.into()),
                            ]
                            .into(),
                            order: ItemOrderTarget::End,
                        },
                        ItemMutation::Link {
                            temp_id: "wa2".into(),
                            parent: ItemRef::Temp("w".into()),
                            child: ItemRef::Temp("a2".into()),
                            relation: WORK_ARTIFACT_RELATION.into(),
                            types: Vec::new(),
                            name: String::new(),
                            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                            order: ItemOrderTarget::End,
                        },
                        ItemMutation::Link {
                            temp_id: "af2".into(),
                            parent: ItemRef::Temp("a2".into()),
                            child: ItemRef::Temp("f2".into()),
                            relation: ARTIFACT_FILE_RELATION.into(),
                            types: Vec::new(),
                            name: String::new(),
                            properties: [
                                (CONFIRMED_PROPERTY.into(), true.into()),
                                (MEDIA_ROLE.into(), "primary".into()),
                                (IS_PREFERRED.into(), true.into()),
                            ]
                            .into(),
                            order: ItemOrderTarget::End,
                        },
                    ],
                )
                .await
                .unwrap();
            let wid = res.created_items["w"].clone();
            if rating.is_some() && crdt_rated_template_uuid.is_nil() {
                crdt_rated_template_uuid = Uuid::parse_str(&wid).unwrap();
            }
            crdt_works_meta.push(ScaleWorkMeta {
                work_id: wid,
                title,
                rating100: rating,
                latest_import_ms: Some(ts2),
                import_day: Some(oracle_shanghai_day(ts2)),
                has_video: is_video_2,
            });
        }

        let init_state = init_lib.state().await.unwrap();
        base_item_count = init_state.item_count as usize;
        base_edge_count = init_state.edge_count as usize;
        init_owner.close().await.unwrap();
    }
    assert!(!crdt_rated_template_uuid.is_nil());

    // 2) Fast bulk SQLite seeding matching exact Weft projection & EAV tables (`weft_item`,
    //    `weft_item_type`, `weft_item_edge`, `weft_item_presence`, `weft_item_eav_int`,
    //    `weft_item_eav_str`, `weft_item_name`, `weft_item_space`) so SQL predicate pushdown
    //    (`rated`, `>= 80`, `sourceProvider`) operates identically on all 50,000 Works!
    let mut scale_works: Vec<ScaleWorkMeta> = Vec::with_capacity(NUM_WORKS + 64);
    let mut scale_clusters: Vec<ScaleClusterMeta> = Vec::with_capacity(NUM_CLUSTERS);
    let mut big_cluster_id = String::new();
    let mut anchor_work_id = String::new();

    {
        let mut conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA synchronous = OFF;
             PRAGMA journal_mode = WAL;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -131072;
             PRAGMA foreign_keys = OFF;",
        )
        .unwrap();

        let tx = conn.transaction().unwrap();
        let space_id: i64 = tx
            .query_row(
                "SELECT space_id FROM weft_item_space_key WHERE app_id = 'trove' AND workspace_id = ?1",
                rusqlite::params![WORKSPACE],
                |r| r.get(0),
            )
            .unwrap();
        let (doc_id, created_by): (String, String) = tx
            .query_row(
                "SELECT doc_id, created_by FROM weft_item WHERE space_id = ?1 LIMIT 1",
                rusqlite::params![space_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let mut next_item_local_id: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(local_id), 0) + 1 FROM weft_item",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut next_edge_local_id: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(local_id), 0) + 1 FROM weft_item_edge",
                [],
                |r| r.get(0),
            )
            .unwrap();

        // Read exact Weft-interned EAV/presence metadata from our real CRDT rated Work!
        let tmpl_work_lid: i64 = tx
            .query_row(
                "SELECT local_id FROM weft_item WHERE space_id = ?1 AND item_id = ?2",
                rusqlite::params![space_id, crdt_rated_template_uuid.as_bytes().as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        let p_rating100 = ensure_name_id(&tx, space_id, RATING100).unwrap();
        let p_source_provider = ensure_name_id(&tx, space_id, SOURCE_PROVIDER).unwrap();
        let (rating_path_id, rating_address): (i64, rusqlite::types::Value) = tx
            .query_row(
                "SELECT path_id, address FROM weft_item_eav_int
                 WHERE space_id = ?1 AND owner_kind = 0 AND owner_key = ?2 LIMIT 1",
                rusqlite::params![space_id, tmpl_work_lid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let (sp_path_id, sp_value_key, sp_slot, sp_value_rest): (
            i64,
            rusqlite::types::Value,
            i64,
            rusqlite::types::Value,
        ) = tx
            .query_row(
                "SELECT path_id, value_key, slot, value_rest FROM weft_item_eav_str
                 WHERE space_id = ?1 AND owner_kind = 0 AND owner_key = ?2 LIMIT 1",
                rusqlite::params![space_id, tmpl_work_lid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();

        // Intern all type & relation dictionary IDs.
        let t_catalog = ensure_name_id(&tx, space_id, catalog::CATALOG_TYPE).unwrap();
        let t_work = ensure_name_id(&tx, space_id, WORK_TYPE).unwrap();
        let t_artifact = ensure_name_id(&tx, space_id, ARTIFACT_TYPE).unwrap();
        let t_file = ensure_name_id(&tx, space_id, FILE_TYPE).unwrap();
        let t_cluster = ensure_name_id(&tx, space_id, SIMILARITY_CLUSTER_TYPE).unwrap();
        let t_dir = ensure_name_id(&tx, space_id, DIRECTORY_TYPE).unwrap();
        let t_tag = ensure_name_id(&tx, space_id, TAG_TYPE).unwrap();

        let r_has_artifact = ensure_name_id(&tx, space_id, WORK_ARTIFACT_RELATION).unwrap();
        let r_representation = ensure_name_id(&tx, space_id, ARTIFACT_FILE_RELATION).unwrap();
        let r_sim_member = ensure_name_id(&tx, space_id, SIMILARITY_MEMBER_RELATION).unwrap();
        let r_contains = ensure_name_id(&tx, space_id, DIRECTORY_RELATION).unwrap();

        let mut ins_item = tx
            .prepare(
                "INSERT INTO weft_item (
                    local_id, space_id, item_id, shuffle_key, doc_id, created_by, kind,
                    types, alive, file_hash, file_size, media_type, projected_bytes,
                    valid_from, title, title_sort, properties, body_ref
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?10, ?11, ?12, 0, ?13, ?14, ?15, NULL)",
            )
            .unwrap();
        let mut ins_type = tx
            .prepare(
                "INSERT INTO weft_item_type (space_id, owner_kind, owner_key, type_id)
                 VALUES (?1, 0, ?2, ?3)",
            )
            .unwrap();
        let mut ins_edge = tx
            .prepare(
                "INSERT INTO weft_item_edge (
                    local_id, space_id, edge_id, doc_id, created_by, parent_id, child_id,
                    parent_key, child_key, relation_id, types, position, alive,
                    projected_bytes, valid_from, name, properties
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, '[]', ?11, 1, ?12, 0, ?13, ?14)",
            )
            .unwrap();
        let mut ins_presence = tx
            .prepare(
                "INSERT INTO weft_item_presence (space_id, owner_kind, owner_key, property_id)
                 VALUES (?1, 0, ?2, ?3)",
            )
            .unwrap();
        let mut ins_eav_int = tx
            .prepare(
                "INSERT INTO weft_item_eav_int (
                    space_id, path_id, value_hi, value_int, address, owner_kind, owner_key
                 ) VALUES (?1, ?2, 0, ?3, ?4, 0, ?5)",
            )
            .unwrap();
        let mut ins_eav_str = tx
            .prepare(
                "INSERT INTO weft_item_eav_str (
                    space_id, path_id, value_key, owner_kind, owner_key, slot, value_rest
                 ) VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6)",
            )
            .unwrap();

        let pos_bytes: &[u8] = &[0x80u8];

        // 2a) Insert 49,980 bulk Works (+ their SQL presence/EAV rows for rating100 & source_provider).
        let mut work_keys: Vec<(i64, [u8; 16], String)> = Vec::with_capacity(NUM_BULK_WORKS);
        let work_types_json = canonical_types_json(&[catalog::CATALOG_TYPE, WORK_TYPE]);
        for w in 0..NUM_BULK_WORKS {
            let lid = next_item_local_id;
            next_item_local_id += 1;
            let uuid = deterministic_uuid(&format!("w:{w}"));
            let ub = *uuid.as_bytes();
            let id_str = uuid.to_string();
            let rating = rating_palette[w % rating_palette.len()];
            let title = if w == 25_000 {
                anchor_work_id = id_str.clone();
                "重庆夜景 Scale Anchor 25000".to_owned()
            } else {
                format!("Scale Work {w:05}")
            };
            let props = match rating {
                Some(r) => {
                    format!(r#"{{"trove:rating100":{r},"trove:source_provider":"scale-bench"}}"#)
                }
                None => r#"{"trove:source_provider":"scale-bench"}"#.to_owned(),
            };
            ins_item
                .execute(rusqlite::params![
                    lid,
                    space_id,
                    ub.as_slice(),
                    shuffle_key_for(&ub),
                    &doc_id,
                    &created_by,
                    "metadata",
                    &work_types_json,
                    Option::<&str>::None,
                    Option::<i64>::None,
                    Option::<&str>::None,
                    props.len() as i64 + title.len() as i64,
                    &title,
                    title.as_bytes(),
                    &props,
                ])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_catalog])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_work])
                .unwrap();
            ins_presence
                .execute(rusqlite::params![space_id, lid, p_source_provider])
                .unwrap();
            ins_eav_str
                .execute(rusqlite::params![
                    space_id,
                    sp_path_id,
                    &sp_value_key,
                    lid,
                    sp_slot,
                    &sp_value_rest,
                ])
                .unwrap();
            if let Some(r) = rating {
                ins_presence
                    .execute(rusqlite::params![space_id, lid, p_rating100])
                    .unwrap();
                ins_eav_int
                    .execute(rusqlite::params![
                        space_id,
                        rating_path_id,
                        r,
                        &rating_address,
                        lid,
                    ])
                    .unwrap();
            }
            work_keys.push((lid, ub, id_str.clone()));
            scale_works.push(ScaleWorkMeta {
                work_id: id_str,
                title,
                rating100: rating,
                latest_import_ms: None,
                import_day: None,
                has_video: false,
            });
        }

        // 2b) Insert 99,960 bulk Artifacts (2 per bulk Work; works 0..50 are undated; cross-day on even works)
        //     and 99,960 `trove:has_artifact` edges.
        let mut art_keys: Vec<(i64, [u8; 16])> = Vec::with_capacity(NUM_BULK_ARTIFACTS);
        let art_types_json = canonical_types_json(&[catalog::CATALOG_TYPE, ARTIFACT_TYPE]);
        let edge_confirmed_props = r#"{"trove:confirmed":true,"trove:source":"scale-bench"}"#;

        for a in 0..NUM_BULK_ARTIFACTS {
            let lid = next_item_local_id;
            next_item_local_id += 1;
            let uuid = deterministic_uuid(&format!("a:{a}"));
            let ub = *uuid.as_bytes();
            let w_idx = a % NUM_BULK_WORKS;
            let ordinal = (a / NUM_BULK_WORKS) as i64 + 1;
            let is_video = a < SIMILAR_FILES || (ordinal == 2 && w_idx.is_multiple_of(4));
            let media_kind = if is_video { "video" } else { "image" };
            let media_mime = if is_video { "video/mp4" } else { "image/jpeg" };
            let import_ms = if w_idx < 50 {
                None // 50 undated Works strictly in unknown-date group!
            } else {
                let day_offset = ((w_idx % 360) as i64) + if ordinal == 2 { 1 } else { 0 };
                let sec_offset = ((w_idx % 86_000) as i64) * 1000 + ordinal * 1000;
                Some(base_day_ms + day_offset * DAY_MS + sec_offset)
            };
            let title = format!("Art {a:06}");
            let props = match import_ms {
                Some(ms) => format!(
                    r#"{{"trove:media_kind":"{media_kind}","trove:media_mime":"{media_mime}","trove:media_role":"primary","trove:page_ordinal":{ordinal},"trove:time:latest_import_ms":{ms}}}"#
                ),
                None => format!(
                    r#"{{"trove:media_kind":"{media_kind}","trove:media_mime":"{media_mime}","trove:media_role":"primary","trove:page_ordinal":{ordinal}}}"#
                ),
            };
            ins_item
                .execute(rusqlite::params![
                    lid,
                    space_id,
                    ub.as_slice(),
                    shuffle_key_for(&ub),
                    &doc_id,
                    &created_by,
                    "metadata",
                    &art_types_json,
                    Option::<&str>::None,
                    Option::<i64>::None,
                    Option::<&str>::None,
                    props.len() as i64 + title.len() as i64,
                    &title,
                    title.as_bytes(),
                    &props,
                ])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_catalog])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_artifact])
                .unwrap();

            let elid = next_edge_local_id;
            next_edge_local_id += 1;
            let euuid = deterministic_uuid(&format!("wa:{a}"));
            let (w_lid, w_ub, _) = &work_keys[w_idx];
            ins_edge
                .execute(rusqlite::params![
                    elid,
                    space_id,
                    euuid.as_bytes().as_slice(),
                    &doc_id,
                    &created_by,
                    w_ub.as_slice(),
                    ub.as_slice(),
                    *w_lid,
                    lid,
                    r_has_artifact,
                    pos_bytes,
                    edge_confirmed_props.len() as i64,
                    "",
                    edge_confirmed_props,
                ])
                .unwrap();

            let sw = &mut scale_works[w_idx];
            if is_video {
                sw.has_video = true;
            }
            if let Some(ms) = import_ms {
                sw.latest_import_ms = Some(sw.latest_import_ms.map_or(ms, |cur| cur.max(ms)));
            }
            art_keys.push((lid, ub));
        }

        for sw in &mut scale_works {
            sw.import_day = sw.latest_import_ms.map(oracle_shanghai_day);
        }
        // Append the 20 real CRDT Works so `scale_works.len() == NUM_WORKS == 50,000`!
        scale_works.extend(crdt_works_meta);
        assert_eq!(scale_works.len(), NUM_WORKS);

        // 2c) Insert 1,000 Directories for the 700,000 standalone Files (dir 0 is a 10,000-file large dir!).
        let mut dir_keys: Vec<(i64, [u8; 16])> = Vec::with_capacity(NUM_DIRS);
        let dir_types_json = canonical_types_json(&[DIRECTORY_TYPE]);
        for d in 0..NUM_DIRS {
            let lid = next_item_local_id;
            next_item_local_id += 1;
            let uuid = deterministic_uuid(&format!("dir:{d}"));
            let ub = *uuid.as_bytes();
            let title = format!("Dir {d:04}");
            ins_item
                .execute(rusqlite::params![
                    lid,
                    space_id,
                    ub.as_slice(),
                    shuffle_key_for(&ub),
                    &doc_id,
                    &created_by,
                    "metadata",
                    &dir_types_json,
                    Option::<&str>::None,
                    Option::<i64>::None,
                    Option::<&str>::None,
                    title.len() as i64 + 2,
                    &title,
                    title.as_bytes(),
                    "{}",
                ])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_dir])
                .unwrap();
            dir_keys.push((lid, ub));
        }

        // 2d) Insert 799,960 bulk Files (`99,960` Artifact-bound + `700,000` Directory-bound).
        struct SimFileKey {
            lid: i64,
            ub: [u8; 16],
            id_str: String,
            size: u64,
            clarity: i64,
            eff_res: i64,
            bitrate: i64,
        }
        let mut sim_files: Vec<SimFileKey> = Vec::with_capacity(SIMILAR_FILES);
        let file_types_json = canonical_types_json(&[FILE_TYPE]);
        let rep_edge_props = r#"{"trove:confirmed":true,"trove:is_preferred":true,"trove:media_role":"primary","trove:variant_key":"original"}"#;

        for f in 0..NUM_BULK_FILES {
            let lid = next_item_local_id;
            next_item_local_id += 1;
            let uuid = deterministic_uuid(&format!("f:{f}"));
            let ub = *uuid.as_bytes();
            let is_sim = f < SIMILAR_FILES;
            let fhash = blake3::hash(ub.as_slice()).to_hex().to_string();
            let (size, mime, title, props) = if is_sim {
                let clarity = 100 - ((f % 40) as i64);
                let eff_res = if f.is_multiple_of(3) {
                    2_073_600
                } else {
                    921_600
                };
                let bitrate = if f.is_multiple_of(2) {
                    10_000_000
                } else {
                    5_000_000
                };
                let sz = 50 * MIB + ((f % 256) as u64) * 4096;
                let props = format!(
                    r#"{{"trove:media:analysis_version":2,"trove:media:bitrate_bps":{bitrate},"trove:media:clarity_grade":"A","trove:media:clarity_score":{clarity},"trove:media:effective_resolution":{eff_res}}}"#
                );
                sim_files.push(SimFileKey {
                    lid,
                    ub,
                    id_str: uuid.to_string(),
                    size: sz,
                    clarity,
                    eff_res,
                    bitrate,
                });
                (sz, "video/mp4", format!("sim-{f:05}.mp4"), props)
            } else {
                let sz = 2 * MIB + ((f % 1024) as u64) * 512;
                (
                    sz,
                    "image/jpeg",
                    format!("file-{f:06}.jpg"),
                    "{}".to_owned(),
                )
            };

            ins_item
                .execute(rusqlite::params![
                    lid,
                    space_id,
                    ub.as_slice(),
                    shuffle_key_for(&ub),
                    &doc_id,
                    &created_by,
                    "file",
                    &file_types_json,
                    &fhash,
                    size as i64,
                    mime,
                    props.len() as i64 + title.len() as i64 + 64,
                    &title,
                    title.as_bytes(),
                    &props,
                ])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_file])
                .unwrap();

            if let Some(&(a_lid, a_ub)) = art_keys.get(f) {
                let elid = next_edge_local_id;
                next_edge_local_id += 1;
                let euuid = deterministic_uuid(&format!("af:{f}"));
                ins_edge
                    .execute(rusqlite::params![
                        elid,
                        space_id,
                        euuid.as_bytes().as_slice(),
                        &doc_id,
                        &created_by,
                        a_ub.as_slice(),
                        ub.as_slice(),
                        a_lid,
                        lid,
                        r_representation,
                        pos_bytes,
                        rep_edge_props.len() as i64,
                        "",
                        rep_edge_props,
                    ])
                    .unwrap();
            } else {
                let stand_idx = f - NUM_BULK_ARTIFACTS;
                let dir_idx = if stand_idx < 10_000 {
                    0
                } else {
                    1 + (stand_idx % (NUM_DIRS - 1))
                };
                let elid = next_edge_local_id;
                next_edge_local_id += 1;
                let euuid = deterministic_uuid(&format!("df:{f}"));
                let (d_lid, d_ub) = dir_keys[dir_idx];
                ins_edge
                    .execute(rusqlite::params![
                        elid,
                        space_id,
                        euuid.as_bytes().as_slice(),
                        &doc_id,
                        &created_by,
                        d_ub.as_slice(),
                        ub.as_slice(),
                        d_lid,
                        lid,
                        r_contains,
                        pos_bytes,
                        title.len() as i64 + 2,
                        &title,
                        "{}",
                    ])
                    .unwrap();
            }
        }

        // 2e) Insert 10,200 Similarity Clusters:
        //     - Cluster 0: `01-exact` + `01-2GB+` (`2 GiB + 128 MiB`) with 132 files!
        //     - Clusters 1..=5,200: `01-exact` + `02-500MB-2GB` (`512..999 MiB` -> 5,200 in SAME band!)
        //     - Clusters 5,201..=10,199: spread across all 4 tiers & all 5 bands (2 files each)
        let cluster_types_json = canonical_types_json(&[SIMILARITY_CLUSTER_TYPE]);
        let mut sim_file_cursor = 0usize;
        let all_tiers = [
            SIM_TIER_EXACT,
            SIM_TIER_HIGH_SIMILAR,
            SIM_TIER_CLIP_OVERLAP,
            SIM_TIER_EDIT_MATCH,
        ];
        let band_bytes_samples = [
            2 * GIB + 64 * MIB,
            700 * MIB,
            300 * MIB,
            100 * MIB,
            20 * MIB,
        ];

        for c in 0..NUM_CLUSTERS {
            let lid = next_item_local_id;
            next_item_local_id += 1;
            let uuid = deterministic_uuid(&format!("cl:{c}"));
            let ub = *uuid.as_bytes();
            let cid_str = uuid.to_string();
            let (tier, reclaimable, member_count) = if c == 0 {
                big_cluster_id = cid_str.clone();
                (SIM_TIER_EXACT, 2 * GIB + 128 * MIB, BIG_CLUSTER_FILES)
            } else if c <= SAME_BAND_CLUSTERS {
                let bytes = (512 + (c as u64 % 480)) * MIB;
                (SIM_TIER_EXACT, bytes, 2)
            } else {
                let rem = c - SAME_BAND_CLUSTERS - 1;
                let tier = all_tiers[rem % all_tiers.len()];
                let mut bytes =
                    band_bytes_samples[(rem / all_tiers.len()) % band_bytes_samples.len()];
                if tier == SIM_TIER_EXACT && bytes >= 2 * GIB {
                    bytes = 300 * MIB;
                }
                (tier, bytes, 2)
            };
            let (band_name, band_order) = oracle_savings_band(reclaimable);
            let tier_order = oracle_tier_order(tier);
            let ckey = format!("G{:05}", c + 1);
            let cnum = (c as i64) + 1;
            let props = format!(
                r#"{{"trove:sim:algo_version":3,"trove:sim:cluster_key":"{ckey}","trove:sim:cluster_num":{cnum},"trove:sim:media_kind":"video","trove:sim:reclaimable_bytes":{reclaimable},"trove:sim:savings_band":"{band_name}","trove:sim:tier":"{tier}"}}"#
            );
            ins_item
                .execute(rusqlite::params![
                    lid,
                    space_id,
                    ub.as_slice(),
                    shuffle_key_for(&ub),
                    &doc_id,
                    &created_by,
                    "metadata",
                    &cluster_types_json,
                    Option::<&str>::None,
                    Option::<i64>::None,
                    Option::<&str>::None,
                    props.len() as i64 + ckey.len() as i64,
                    &ckey,
                    ckey.as_bytes(),
                    &props,
                ])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_cluster])
                .unwrap();

            let slice = &sim_files[sim_file_cursor..sim_file_cursor + member_count];
            sim_file_cursor += member_count;

            for (mi, sf) in slice.iter().enumerate() {
                let elid = next_edge_local_id;
                next_edge_local_id += 1;
                let euuid = deterministic_uuid(&format!("sm:{c}:{mi}"));
                let rank = (mi as i64) + 1;
                let eprops = format!(
                    r#"{{"trove:sim:clarity_grade":"A","trove:sim:clarity_score":{},"trove:sim:effective_resolution":{},"trove:sim:rank":{rank},"trove:sim:sort_ordinal":{rank}}}"#,
                    sf.clarity, sf.eff_res
                );
                ins_edge
                    .execute(rusqlite::params![
                        elid,
                        space_id,
                        euuid.as_bytes().as_slice(),
                        &doc_id,
                        &created_by,
                        ub.as_slice(),
                        sf.ub.as_slice(),
                        lid,
                        sf.lid,
                        r_sim_member,
                        pos_bytes,
                        eprops.len() as i64,
                        "",
                        &eprops,
                    ])
                    .unwrap();
            }

            let mut ordered: Vec<&SimFileKey> = slice.iter().collect();
            ordered.sort_by(|a, b| {
                b.clarity
                    .cmp(&a.clarity)
                    .then_with(|| b.eff_res.cmp(&a.eff_res))
                    .then_with(|| b.bitrate.cmp(&a.bitrate))
                    .then_with(|| b.size.cmp(&a.size))
                    .then_with(|| a.id_str.cmp(&b.id_str))
            });
            scale_clusters.push(ScaleClusterMeta {
                cluster_id: cid_str,
                tier,
                savings_band: band_name,
                savings_band_order: band_order,
                tier_order,
                expected_ordered_file_ids: ordered.into_iter().map(|s| s.id_str.clone()).collect(),
            });
        }
        assert_eq!(sim_file_cursor, SIMILAR_FILES);

        // 2f) Insert remaining Tag items to hit EXACTLY 1,000,000 total live Items!
        let inserted_so_far =
            NUM_BULK_WORKS + NUM_BULK_ARTIFACTS + NUM_DIRS + NUM_BULK_FILES + NUM_CLUSTERS;
        let remaining_tags = TARGET_TOTAL_ITEMS
            .checked_sub(base_item_count + inserted_so_far)
            .expect("target must exceed structured item counts");
        let tag_types_json = canonical_types_json(&[catalog::CATALOG_TYPE, TAG_TYPE]);
        for t in 0..remaining_tags {
            let lid = next_item_local_id;
            next_item_local_id += 1;
            let uuid = deterministic_uuid(&format!("tag:{t}"));
            let ub = *uuid.as_bytes();
            let title = format!("Tag {t:05}");
            ins_item
                .execute(rusqlite::params![
                    lid,
                    space_id,
                    ub.as_slice(),
                    shuffle_key_for(&ub),
                    &doc_id,
                    &created_by,
                    "metadata",
                    &tag_types_json,
                    Option::<&str>::None,
                    Option::<i64>::None,
                    Option::<&str>::None,
                    title.len() as i64 + 2,
                    &title,
                    title.as_bytes(),
                    "{}",
                ])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_catalog])
                .unwrap();
            ins_type
                .execute(rusqlite::params![space_id, lid, t_tag])
                .unwrap();
        }

        let total_items_final = (base_item_count + inserted_so_far + remaining_tags) as i64;
        let total_edges_final =
            (base_edge_count + NUM_BULK_ARTIFACTS + NUM_BULK_FILES + SIMILAR_FILES) as i64;
        tx.execute(
            "UPDATE weft_item_space
             SET item_records = ?1, item_count = ?1, edge_records = ?2, edge_count = ?2
             WHERE app_id = 'trove' AND workspace_id = ?3",
            rusqlite::params![total_items_final, total_edges_final, WORKSPACE],
        )
        .unwrap();

        drop(ins_item);
        drop(ins_type);
        drop(ins_edge);
        drop(ins_presence);
        drop(ins_eav_int);
        drop(ins_eav_str);
        tx.commit().unwrap();
        conn.execute_batch("PRAGMA synchronous = NORMAL; ANALYZE;")
            .unwrap();
    }
    let seed_ms = elapsed_ms(seed_start);

    // 3) Reopen cleanly via production `Owner::open_existing` and mount store-side
    //    `ViewQueryService` + `ViewQueryClient` over Connect RPC!
    let owner = Owner::open_existing(&url).await.unwrap();
    let library = Library::local(owner.clone(), WORKSPACE);
    let state = library.state().await.unwrap();
    assert_eq!(
        state.item_count, TARGET_TOTAL_ITEMS as u64,
        "1M-item database must report exactly 1,000,000 live Items"
    );

    const {
        assert!(
            DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS >= 2_000_000,
            "index cache row budget must exceed 200k scale (>= 2,000,000)"
        );
    }
    let node = ConnectedViewNode::connect(owner.clone(), WORKSPACE);
    let vq = ViewQueryClient::new(node.client.clone(), WORKSPACE);
    assert!(
        node.service.cache_stats().max_total_rows >= 2_000_000,
        "store-side ViewQueryService cache must expose >= 2,000,000 row budget"
    );

    // Build independent Ground-Truth Oracles for all 50,000 Works, 25,000 Rated Works,
    // and 10,200 Similar Clusters (20,530 leaf rows).
    let oracle_start = Instant::now();
    let sort_recent_oracle = |works: &[ScaleWorkMeta]| -> Vec<usize> {
        let mut ids: Vec<usize> = (0..works.len()).collect();
        ids.sort_by(|&ai, &bi| {
            let a = &works[ai];
            let b = &works[bi];
            let day_cmp = match (&a.import_day, &b.import_day) {
                (Some(da), Some(db)) => db.cmp(da),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            let ts_cmp = match (a.latest_import_ms, b.latest_import_ms) {
                (Some(ta), Some(tb)) => tb.cmp(&ta),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            day_cmp.then(ts_cmp).then_with(|| a.work_id.cmp(&b.work_id))
        });
        ids
    };
    let sort_rated_oracle = |works: &[ScaleWorkMeta]| -> Vec<usize> {
        let mut ids: Vec<usize> = (0..works.len())
            .filter(|&i| works[i].rating100.is_some())
            .collect();
        ids.sort_by(|&ai, &bi| {
            works[ai]
                .title
                .cmp(&works[bi].title)
                .then_with(|| works[ai].work_id.cmp(&works[bi].work_id))
        });
        ids
    };

    let oracle_recent_ids = sort_recent_oracle(&scale_works);
    let mut oracle_rated_ids = sort_rated_oracle(&scale_works);

    let build_similar_oracle = |seed: &str| -> Vec<String> {
        let mut keys: Vec<(i64, &str, i64, &str, String, &str, usize)> = scale_clusters
            .iter()
            .enumerate()
            .map(|(idx, c)| {
                let rhex = oracle_random_key_hex(seed, &[c.tier, c.savings_band], &c.cluster_id);
                (
                    c.tier_order,
                    c.tier,
                    c.savings_band_order,
                    c.savings_band,
                    rhex,
                    c.cluster_id.as_str(),
                    idx,
                )
            })
            .collect();
        keys.sort_by(|a, b| {
            (a.0, a.1, a.2, a.3, a.4.as_str(), a.5).cmp(&(b.0, b.1, b.2, b.3, b.4.as_str(), b.5))
        });
        let mut row_ids = Vec::with_capacity(SIMILAR_FILES);
        for (_, _, _, _, _, _, idx) in keys {
            let c = &scale_clusters[idx];
            for fid in &c.expected_ordered_file_ids {
                row_ids.push(format!("{}:{fid}", c.cluster_id));
            }
        }
        row_ids
    };
    let oracle_sim_row_ids = build_similar_oracle(sim_seed_1);
    assert_eq!(oracle_sim_row_ids.len(), SIMILAR_FILES);
    let oracle_ms = elapsed_ms(oracle_start);

    // ========================================================================
    // Benchmark 1: `recent_imports` via store-side `ViewQueryClient`
    // (Cold build + 100-page full per-row Oracle verification + 100-sample warm P50/P95)
    // ========================================================================
    let t0 = Instant::now();
    let recent_cold = vq
        .query_view_page(&recent_spec, ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    let recent_cold_ms = elapsed_ms(t0);
    assert_eq!(recent_cold.total_rows, NUM_WORKS as u64);

    let mut recent_page_cursors: Vec<(usize, String)> = Vec::new();
    let mut cur = recent_cold.next_cursor.clone();
    let mut prev_page_10_cursor = String::new();
    let mut recent_seen = BTreeSet::new();
    for (i, row) in recent_cold.rows.iter().enumerate() {
        assert_eq!(row.row_id, scale_works[oracle_recent_ids[i]].work_id);
        assert!(recent_seen.insert(row.row_id.clone()));
    }
    for page_num in 2..=100usize {
        let tok = cur.clone().expect("recent_imports must have >= 100 pages");
        if page_num <= 10 || page_num == 50 || page_num == 100 {
            recent_page_cursors.push((page_num, tok.clone()));
        }
        let page = vq
            .query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: Some(tok),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        let start = (page_num - 1) * DEFAULT_PAGE_SIZE as usize;
        for (i, row) in page.rows.iter().enumerate() {
            assert_eq!(
                row.row_id,
                scale_works[oracle_recent_ids[start + i]].work_id,
                "recent_imports Oracle mismatch on page {page_num}"
            );
            assert!(recent_seen.insert(row.row_id.clone()));
        }
        if page_num == 10 {
            prev_page_10_cursor = page.prev_cursor.clone().unwrap();
        }
        cur = page.next_cursor;
    }
    assert_eq!(recent_seen.len(), 100 * DEFAULT_PAGE_SIZE as usize);
    let recent_cursor_p50 = recent_page_cursors
        .iter()
        .find(|(n, _)| *n == 50)
        .unwrap()
        .1
        .clone();
    let recent_cursor_p100 = recent_page_cursors
        .iter()
        .find(|(n, _)| *n == 100)
        .unwrap()
        .1
        .clone();

    let mut recent_init_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut recent_p10_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut recent_p50_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut recent_p100_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut recent_back_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut recent_anchor_samples = Vec::with_capacity(BENCH_ROUNDS);

    for _ in 0..BENCH_ROUNDS {
        let s = Instant::now();
        let p = vq
            .query_view_page(&recent_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        recent_init_samples.push(elapsed_ms(s));
        assert_eq!(p.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let mut c = p.next_cursor;
        for _ in 2..=10 {
            let np = vq
                .query_view_page(
                    &recent_spec,
                    ViewQueryRequest {
                        cursor: c,
                        ..Default::default()
                    },
                    &[],
                )
                .await
                .unwrap();
            c = np.next_cursor;
        }
        recent_p10_samples.push(elapsed_ms(s) / 9.0);

        let s = Instant::now();
        let p50 = vq
            .query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: Some(recent_cursor_p50.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        recent_p50_samples.push(elapsed_ms(s));
        assert_eq!(p50.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let p100 = vq
            .query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: Some(recent_cursor_p100.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        recent_p100_samples.push(elapsed_ms(s));
        assert_eq!(p100.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let back = vq
            .query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: Some(prev_page_10_cursor.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        recent_back_samples.push(elapsed_ms(s));
        assert_eq!(back.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let anc = vq
            .locate_view_anchor(
                &recent_spec,
                ItemQueryScope::All,
                ViewAnchor {
                    row_id: anchor_work_id.clone(),
                    last_known_keys: None,
                },
                DEFAULT_PAGE_SIZE,
                &[],
            )
            .await
            .unwrap();
        recent_anchor_samples.push(elapsed_ms(s));
        assert_eq!(anc.anchor_exact, Some(true));
        assert_eq!(anc.rows[anc.anchor_index.unwrap()].row_id, anchor_work_id);
    }

    // ========================================================================
    // Benchmark 2: `rated` (Honest cold SQL-pushed build on fresh Library +
    // full 100-page Oracle verification + 100-sample warm P50/P95 via ViewQueryClient)
    // ========================================================================
    let cold_rated_lib = Library::local(owner.clone(), WORKSPACE);
    let t0 = Instant::now();
    let rated_true_cold = cold_rated_lib
        .view_engine()
        .query_spec(&rated_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let rated_cold_ms = elapsed_ms(t0);
    assert_eq!(rated_true_cold.total_rows, oracle_rated_ids.len() as u64);
    for (i, row) in rated_true_cold.rows.iter().enumerate() {
        assert_eq!(row.row_id, scale_works[oracle_rated_ids[i]].work_id);
    }
    drop(cold_rated_lib);

    // On store-side `ViewQueryService`, `rated` reuses the warm Work projection (0 extra full builds!)
    let t0_warm_reuse = Instant::now();
    let rated_rpc_p1 = vq
        .query_view_page(&rated_spec, ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    let rated_warm_projection_reuse_ms = elapsed_ms(t0_warm_reuse);
    assert_eq!(rated_rpc_p1.total_rows, oracle_rated_ids.len() as u64);
    assert_eq!(
        node.service.projection_stats().full_builds,
        1,
        "store-side rated query must reuse warm Work projection without a second full scan"
    );
    let mut r_cur = rated_rpc_p1.next_cursor.clone();
    let mut rated_cursor_p50 = String::new();
    let mut rated_cursor_p100 = String::new();
    for page_num in 2..=100usize {
        let tok = r_cur.clone().expect("rated must have >= 100 pages");
        if page_num == 50 {
            rated_cursor_p50 = tok.clone();
        }
        if page_num == 100 {
            rated_cursor_p100 = tok.clone();
        }
        let page = vq
            .query_view_page(
                &rated_spec,
                ViewQueryRequest {
                    cursor: Some(tok),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        let start = (page_num - 1) * DEFAULT_PAGE_SIZE as usize;
        for (i, row) in page.rows.iter().enumerate() {
            assert_eq!(
                row.row_id,
                scale_works[oracle_rated_ids[start + i]].work_id,
                "rated Oracle mismatch on page {page_num}"
            );
        }
        r_cur = page.next_cursor;
    }

    let mut rated_init_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut rated_p50_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut rated_p100_samples = Vec::with_capacity(BENCH_ROUNDS);
    for _ in 0..BENCH_ROUNDS {
        let s = Instant::now();
        let p = vq
            .query_view_page(&rated_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        rated_init_samples.push(elapsed_ms(s));
        assert_eq!(p.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let p50 = vq
            .query_view_page(
                &rated_spec,
                ViewQueryRequest {
                    cursor: Some(rated_cursor_p50.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        rated_p50_samples.push(elapsed_ms(s));
        assert_eq!(p50.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let p100 = vq
            .query_view_page(
                &rated_spec,
                ViewQueryRequest {
                    cursor: Some(rated_cursor_p100.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        rated_p100_samples.push(elapsed_ms(s));
        assert_eq!(p100.rows.len(), DEFAULT_PAGE_SIZE as usize);
    }

    // ========================================================================
    // Benchmark 2b: >200,000-row Compact Index Cache Residency Proof
    // (Verify 250k+ resident sorted index rows stay cached with ZERO evictions!)
    // ========================================================================
    let extra_order_variants: Vec<Vec<ScopedOrder>> = vec![
        vec![ScopedOrder::field(
            std::iter::empty::<&str>(),
            "work.title",
            OrderDirection::Asc,
        )],
        vec![ScopedOrder::field(
            std::iter::empty::<&str>(),
            "work.title",
            OrderDirection::Desc,
        )],
        vec![ScopedOrder::field(
            std::iter::empty::<&str>(),
            "work.latestImport",
            OrderDirection::Asc,
        )],
        vec![
            ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.rating100",
                OrderDirection::Desc,
            ),
            ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.title",
                OrderDirection::Asc,
            ),
        ],
    ];
    for orders in extra_order_variants {
        let mut alt_spec = recent_spec.clone();
        alt_spec.query.groups.clear();
        alt_spec.query.orders = orders;
        let alt_p1 = vq
            .query_view_page(&alt_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        assert_eq!(alt_p1.total_rows, NUM_WORKS as u64);
    }
    let cache_over_200k = node.service.cache_stats();
    assert!(
        cache_over_200k.total_rows > 200_000,
        "resident compact index rows must exceed 200,000 (got {})",
        cache_over_200k.total_rows
    );
    assert_eq!(
        cache_over_200k.evictions, 0,
        "2M-row cache budget must hold >200k index rows with ZERO evictions"
    );
    // Re-querying `recent_imports` page 1 & page 100 must hit cache with ZERO additional misses!
    let _ = vq
        .query_view_page(&recent_spec, ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    let _ = vq
        .query_view_page(
            &recent_spec,
            ViewQueryRequest {
                cursor: Some(recent_cursor_p100.clone()),
                ..Default::default()
            },
            &[],
        )
        .await
        .unwrap();
    let cache_after_recheck = node.service.cache_stats();
    assert_eq!(
        cache_after_recheck.misses, cache_over_200k.misses,
        ">200k cached index must serve subsequent pages without evicting or rescanning"
    );
    assert!(cache_after_recheck.hits >= cache_over_200k.hits + 2);

    // ========================================================================
    // Benchmark 3: `similar` (10,200 clusters, 5,200 same-band, 132-file cluster)
    // (Cold build + full 100-page Oracle parity + 100-sample warm P50/P95)
    // ========================================================================
    let t0 = Instant::now();
    let sim_cold = vq
        .query_saved_view_page(saved_similar_id.clone(), ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    let sim_cold_ms = elapsed_ms(t0);
    assert_eq!(sim_cold.total_rows, SIMILAR_FILES as u64);

    let mut s_cur = sim_cold.next_cursor.clone();
    let mut sim_seen = BTreeSet::new();
    let mut big_cluster_collected = Vec::new();
    for (i, row) in sim_cold.rows.iter().enumerate() {
        assert_eq!(row.row_id, oracle_sim_row_ids[i]);
        assert!(sim_seen.insert(row.row_id.clone()));
        let m = unwrap_similar(&row.payload);
        if m.cluster.cluster_id == big_cluster_id {
            big_cluster_collected.push((m.file_id.clone(), m.clarity_rank));
        }
    }
    let mut sim_cursor_p50 = String::new();
    let mut sim_cursor_p100 = String::new();
    let mut sim_prev_p10 = String::new();
    let mut deep_band_anchor_row_id = String::new();

    for page_num in 2..=100usize {
        let tok = s_cur.clone().expect("similar must have >= 100 pages");
        if page_num == 50 {
            sim_cursor_p50 = tok.clone();
        }
        if page_num == 100 {
            sim_cursor_p100 = tok.clone();
        }
        let page = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: Some(tok),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        let start = (page_num - 1) * DEFAULT_PAGE_SIZE as usize;
        for (i, row) in page.rows.iter().enumerate() {
            assert_eq!(
                row.row_id,
                oracle_sim_row_ids[start + i],
                "similar Oracle mismatch on page {page_num}"
            );
            assert!(sim_seen.insert(row.row_id.clone()));
            if page_num <= 4 {
                let m = unwrap_similar(&row.payload);
                if m.cluster.cluster_id == big_cluster_id {
                    big_cluster_collected.push((m.file_id.clone(), m.clarity_rank));
                }
            }
        }
        if page_num == 2 || page_num == 3 {
            assert!(
                page.sections
                    .iter()
                    .any(|sec| sec.group_key == big_cluster_id && sec.continued_from_previous),
                "page {page_num} must mark 132-file cluster section as continued_from_previous"
            );
        }
        if page_num == 10 {
            sim_prev_p10 = page.prev_cursor.clone().unwrap();
        }
        if page_num == 50 {
            let m0 = unwrap_similar(&page.rows[0].payload);
            assert_eq!(m0.cluster.tier, SIM_TIER_EXACT);
            assert_eq!(
                m0.cluster.savings_band, SIM_SAVINGS_500MB_2GB,
                "page 50 must lie inside the 5,200-cluster same-band partition"
            );
            deep_band_anchor_row_id = page.rows[32].row_id.clone();
        }
        s_cur = page.next_cursor;
    }
    assert_eq!(sim_seen.len(), 100 * DEFAULT_PAGE_SIZE as usize);

    assert_eq!(big_cluster_collected.len(), BIG_CLUSTER_FILES);
    for (idx, (fid, rank)) in big_cluster_collected.iter().enumerate() {
        assert_eq!(fid, &scale_clusters[0].expected_ordered_file_ids[idx]);
        assert_eq!(*rank, (idx as i64) + 1);
    }

    let mut sim_init_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut sim_expand_132_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut sim_p50_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut sim_p100_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut sim_back_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut sim_anchor_samples = Vec::with_capacity(BENCH_ROUNDS);

    for _ in 0..BENCH_ROUNDS {
        let s = Instant::now();
        let p1 = vq
            .query_saved_view_page(saved_similar_id.clone(), ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        sim_init_samples.push(elapsed_ms(s));

        let s = Instant::now();
        let p2 = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: p1.next_cursor,
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        let p3 = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: p2.next_cursor,
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        sim_expand_132_samples.push(elapsed_ms(s));
        assert_eq!(p3.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let p50 = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: Some(sim_cursor_p50.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        sim_p50_samples.push(elapsed_ms(s));
        assert_eq!(p50.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let p100 = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: Some(sim_cursor_p100.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        sim_p100_samples.push(elapsed_ms(s));
        assert_eq!(p100.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let back = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: Some(sim_prev_p10.clone()),
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        sim_back_samples.push(elapsed_ms(s));
        assert_eq!(back.rows.len(), DEFAULT_PAGE_SIZE as usize);

        let s = Instant::now();
        let anc = vq
            .locate_saved_view_anchor(
                saved_similar_id.clone(),
                ItemQueryScope::All,
                ViewAnchor {
                    row_id: deep_band_anchor_row_id.clone(),
                    last_known_keys: None,
                },
                DEFAULT_PAGE_SIZE,
                &[],
            )
            .await
            .unwrap();
        sim_anchor_samples.push(elapsed_ms(s));
        assert_eq!(anc.anchor_exact, Some(true));
        assert_eq!(
            anc.rows[anc.anchor_index.unwrap()].row_id,
            deep_band_anchor_row_id
        );
    }

    // ========================================================================
    // Benchmark 4: Incremental Post-Rating & Post-Import Delta Refresh +
    // Concurrent Imports During 100-Page Scrolling (ZERO Full Cold Rebuilds!)
    // ========================================================================
    // Recent Imports uses the SQLite RecentFacts fast path (0 full Work builds),
    // `rated` builds the rating-filtered Work projection (1), Benchmark 2b builds
    // the unfiltered Work projection (2), and `similar` builds the Similar projection (3).
    let proj_before_inc = node.service.projection_stats();
    assert_eq!(
        proj_before_inc.full_builds, 3,
        "only 1 filtered Rated + 1 unfiltered Works + 1 Similar cold build before incremental benchmarks"
    );

    // 4a) 20 rounds of post-rating incremental delta refresh on real CRDT Works in the 1M-item DB:
    let mut post_rating_recent_samples = Vec::with_capacity(INCREMENTAL_ROUNDS);
    let mut post_rating_rated_samples = Vec::with_capacity(INCREMENTAL_ROUNDS);
    for round in 0..INCREMENTAL_ROUNDS {
        let w_idx = NUM_BULK_WORKS + (round % NUM_CRDT_WORKS);
        let wid = scale_works[w_idx].work_id.clone();
        let new_stars: u8 = if scale_works[w_idx].rating100.is_some() {
            0 // clear rating -> exits `rated`!
        } else {
            5 // 5 stars -> enters `rated`!
        };
        let new_rating = if new_stars == 0 {
            None
        } else {
            Some(i64::from(new_stars) * 20)
        };
        library
            .catalog()
            .patch_work_metadata(
                &wid,
                &WorkMetadataPatch::for_stars(new_stars).unwrap(),
                None,
                None,
            )
            .await
            .unwrap();
        scale_works[w_idx].rating100 = new_rating;
        oracle_rated_ids = sort_rated_oracle(&scale_works);

        let s_recent = Instant::now();
        let r_p1 = vq
            .query_view_page(&recent_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        post_rating_recent_samples.push(elapsed_ms(s_recent));
        assert_eq!(r_p1.total_rows, scale_works.len() as u64);

        let s_rated = Instant::now();
        let rated_p1 = vq
            .query_view_page(&rated_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        post_rating_rated_samples.push(elapsed_ms(s_rated));
        assert_eq!(rated_p1.total_rows, oracle_rated_ids.len() as u64);

        let pstats = node.service.projection_stats();
        assert_eq!(
            pstats.full_builds, proj_before_inc.full_builds,
            "round {round}: post-rating refresh must NEVER trigger a full cold rebuild"
        );
        assert_eq!(pstats.last_incremental_entities_updated, 1);
    }

    // 4b) 20 rounds of post-import incremental delta refresh (new Work+Artifact+File at top of `recent_imports`):
    let mut post_import_delta_samples = Vec::with_capacity(INCREMENTAL_ROUNDS);
    let future_import_base_ms = shanghai_ms(2026, 6, 1, 10, 0, 0);
    for round in 0..INCREMENTAL_ROUNDS {
        let ts = future_import_base_ms + (round as i64) * 2_000;
        let title = format!("Live Incremental Import {round:03}");
        let (ow, _, _) = seed_work(
            &library,
            &title,
            Some(100),
            None,
            vec![ArtifactSeed {
                title: "inc-img",
                media_kind: "image",
                media_mime: "image/jpeg",
                media_role: "primary",
                page_ordinal: 1,
                latest_import_ms: Some(ts),
                first_import_ms: None,
                reps: vec![("inc.jpg", "original", true, 4096)],
            }],
        )
        .await;
        let new_wid = ow.work_id.clone();
        scale_works.push(ScaleWorkMeta {
            work_id: new_wid.clone(),
            title,
            rating100: Some(100),
            latest_import_ms: Some(ts),
            import_day: Some(oracle_shanghai_day(ts)),
            has_video: false,
        });

        let s_imp = Instant::now();
        let p1 = vq
            .query_view_page(&recent_spec, ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        post_import_delta_samples.push(elapsed_ms(s_imp));
        assert_eq!(p1.total_rows, scale_works.len() as u64);
        assert_eq!(
            p1.rows[0].row_id, new_wid,
            "newly imported Work must appear immediately at row 0"
        );
        let pstats = node.service.projection_stats();
        assert_eq!(
            pstats.full_builds, proj_before_inc.full_builds,
            "round {round}: post-import refresh must NEVER trigger a full cold rebuild"
        );
        assert_eq!(pstats.last_incremental_entities_updated, 1);
    }

    // 4c) Concurrent background imports DURING 100-page scrolling over `ViewQueryClient`:
    // Fetch page 1 first so `last_anchor_id` is ALWAYS populated and background imports
    // genuinely trigger mid-scroll cursor `Aborted` + shifted-row `locate_view_anchor` relocation!
    let mut concurrent_pages_scrolled = 0usize;
    let mut concurrent_aborts_relocated = 0usize;
    let mut relocated_tail_rows_consumed = 0usize;
    let mut seen_row_ids: BTreeSet<String> = BTreeSet::new();
    let mut emitted_rows: Vec<String> = Vec::with_capacity(110 * DEFAULT_PAGE_SIZE as usize);
    let first_scroll_page = vq
        .query_view_page(&recent_spec, ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    assert_eq!(first_scroll_page.rows.len(), DEFAULT_PAGE_SIZE as usize);
    for row in &first_scroll_page.rows {
        assert!(seen_row_ids.insert(row.row_id.clone()));
        emitted_rows.push(row.row_id.clone());
    }
    let mut last_anchor_id: Option<String> =
        Some(first_scroll_page.rows.last().unwrap().row_id.clone());
    let mut scroll_cursor: Option<String> = first_scroll_page.next_cursor;
    concurrent_pages_scrolled += 1;

    const CONCURRENT_IMPORT_COUNT: usize = 12;
    let bg_owner = owner.clone();
    let concurrent_base_ms = shanghai_ms(2026, 6, 2, 10, 0, 0);
    let bg_importer = tokio::spawn(async move {
        let bg_lib = Library::local(bg_owner, WORKSPACE);
        let mut added = Vec::with_capacity(CONCURRENT_IMPORT_COUNT);
        for i in 0..CONCURRENT_IMPORT_COUNT {
            let ts = concurrent_base_ms + (i as i64) * 2_000;
            let title = format!("Concurrent Scroll Import {i:02}");
            let (ow, _, _) = seed_work(
                &bg_lib,
                &title,
                Some(80),
                None,
                vec![ArtifactSeed {
                    title: "cs-img",
                    media_kind: "image",
                    media_mime: "image/jpeg",
                    media_role: "primary",
                    page_ordinal: 1,
                    latest_import_ms: Some(ts),
                    first_import_ms: None,
                    reps: vec![("cs.jpg", "original", true, 2048)],
                }],
            )
            .await;
            added.push(ScaleWorkMeta {
                work_id: ow.work_id,
                title,
                rating100: Some(80),
                latest_import_ms: Some(ts),
                import_day: Some(oracle_shanghai_day(ts)),
                has_video: false,
            });
            tokio::time::sleep(Duration::from_millis(35)).await;
        }
        added
    });

    while concurrent_pages_scrolled < 100 {
        match vq
            .query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: scroll_cursor.clone(),
                    ..Default::default()
                },
                &[],
            )
            .await
        {
            Ok(page) => {
                assert_eq!(page.rows.len(), DEFAULT_PAGE_SIZE as usize);
                for row in &page.rows {
                    assert!(
                        seen_row_ids.insert(row.row_id.clone()),
                        "duplicate row `{}` emitted during concurrent scroll page {}",
                        row.row_id,
                        concurrent_pages_scrolled + 1
                    );
                    emitted_rows.push(row.row_id.clone());
                }
                last_anchor_id = Some(page.rows.last().unwrap().row_id.clone());
                scroll_cursor = page.next_cursor;
                concurrent_pages_scrolled += 1;
            }
            Err(err) if err.code == ErrorCode::Aborted => {
                concurrent_aborts_relocated += 1;
                if let Some(ref anchor_id) = last_anchor_id {
                    let relocated = loop {
                        match vq
                            .locate_view_anchor(
                                &recent_spec,
                                ItemQueryScope::All,
                                ViewAnchor {
                                    row_id: anchor_id.clone(),
                                    last_known_keys: None,
                                },
                                DEFAULT_PAGE_SIZE,
                                &[],
                            )
                            .await
                        {
                            Ok(p) => break p,
                            Err(e) if e.code == ErrorCode::Aborted => continue,
                            Err(e) => panic!("unexpected relocate error: {e}"),
                        }
                    };
                    assert_eq!(relocated.anchor_exact, Some(true));
                    let anchor_idx = relocated
                        .anchor_index
                        .expect("relocated page must carry anchor_index");
                    assert_eq!(
                        relocated.rows[anchor_idx].row_id, *anchor_id,
                        "relocated anchor_index must match previous last row"
                    );
                    // Consume all rows strictly AFTER the anchor on `relocated` so shifted rows
                    // are NEVER skipped before advancing to `relocated.next_cursor`!
                    let tail = &relocated.rows[anchor_idx + 1..];
                    for row in tail {
                        assert!(
                            seen_row_ids.insert(row.row_id.clone()),
                            "duplicate row `{}` emitted in relocated tail",
                            row.row_id
                        );
                        emitted_rows.push(row.row_id.clone());
                    }
                    relocated_tail_rows_consumed += tail.len();
                    if let Some(last_tail) = tail.last() {
                        last_anchor_id = Some(last_tail.row_id.clone());
                    }
                    scroll_cursor = relocated.next_cursor;
                } else {
                    scroll_cursor = None;
                }
            }
            Err(err) => panic!("unexpected error during concurrent scroll: {err}"),
        }
    }
    let concurrent_added = bg_importer.await.unwrap();
    scale_works.extend(concurrent_added);

    assert!(
        concurrent_aborts_relocated > 0 && relocated_tail_rows_consumed > 0,
        "concurrent mid-scroll imports MUST trigger Aborted relocation and consume shifted tail rows (aborts={concurrent_aborts_relocated}, tail_rows={relocated_tail_rows_consumed})"
    );

    // Verify ZERO skipped rows, ZERO duplicate rows, and 100% contiguous Oracle continuity across
    // ALL emitted rows from the concurrent scroll + every relocation transition!
    let oracle_recent_after_concurrent = sort_recent_oracle(&scale_works);
    assert!(!emitted_rows.is_empty());
    assert_eq!(emitted_rows.len(), seen_row_ids.len());
    let first_emitted_pos = oracle_recent_after_concurrent
        .iter()
        .position(|&idx| scale_works[idx].work_id == emitted_rows[0])
        .expect("first concurrent-scrolled row must exist in final Oracle");
    assert!(
        first_emitted_pos <= CONCURRENT_IMPORT_COUNT,
        "all background imports insert strictly ahead of initial scroll start (got offset {first_emitted_pos})"
    );
    for (j, rid) in emitted_rows.iter().enumerate() {
        assert_eq!(
            rid,
            &scale_works[oracle_recent_after_concurrent[first_emitted_pos + j]].work_id,
            "concurrent scroll continuity gap or mismatch at emitted index {j} (aborts={concurrent_aborts_relocated}, tail_rows={relocated_tail_rows_consumed})"
        );
    }

    // Also verify 100% Oracle parity across ALL 100 pages from index 0 after concurrent imports settled!
    let mut c_cur: Option<String> = None;
    for page_num in 1..=100usize {
        let page = vq
            .query_view_page(
                &recent_spec,
                ViewQueryRequest {
                    cursor: c_cur,
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        assert_eq!(page.total_rows, scale_works.len() as u64);
        let start = (page_num - 1) * DEFAULT_PAGE_SIZE as usize;
        for (i, row) in page.rows.iter().enumerate() {
            assert_eq!(
                row.row_id,
                scale_works[oracle_recent_after_concurrent[start + i]].work_id,
                "post-concurrent-import Oracle mismatch on page {page_num}"
            );
        }
        c_cur = page.next_cursor;
    }
    let proj_after_inc = node.service.projection_stats();
    assert_eq!(
        proj_after_inc.full_builds, proj_before_inc.full_builds,
        "concurrent imports + 100-page scroll must NEVER trigger a full cold rebuild"
    );
    assert!(proj_after_inc.incremental_updates > proj_before_inc.incremental_updates);

    // ========================================================================
    // Benchmark 3b: 100-Sample Persisted `ViewStore` Re-Randomize (`G02`/`E05`)
    // (Real `ViewStore::replace` seed save + `ViewQueryClient::query_saved_view_page`
    //  reload, P95 <= 1s, ZERO full Similar cluster rebuilds, AND multi-page
    //  randomized `02-500MB-2GB` band cluster-order verification beyond the
    //  invariant 132-row leading `01-2GB+` cluster!)
    // ========================================================================
    // Helper: extract ordered distinct cluster IDs from `02-500MB-2GB` band rows.
    let extract_sim_band_clusters =
        |rows: &[trove_core::library::views::ViewResultRow]| -> Vec<String> {
            let mut out = Vec::new();
            for r in rows {
                if r.group_path.first().map(String::as_str) == Some(SIM_TIER_EXACT)
                    && r.group_path.get(1).map(String::as_str) == Some(SIM_SAVINGS_500MB_2GB)
                    && let Some(cid) = r.group_path.get(2)
                    && out.last() != Some(cid)
                {
                    out.push(cid.clone());
                }
            }
            out
        };
    const RERAND_VERIFY_PAGES: usize = 6; // 384 rows: 132 rows of `big_cluster` + first 126 randomized `02-500MB-2GB` clusters!

    // First bring Similar projection up to the post-import `change_head` cleanly (0 clusters affected)
    // and capture the ACTUAL baseline cluster sequence across pages 1..=6 BEFORE re-randomization!
    let mut before_rerand_rows =
        Vec::with_capacity(RERAND_VERIFY_PAGES * DEFAULT_PAGE_SIZE as usize);
    let mut b_cur: Option<String> = None;
    for _ in 0..RERAND_VERIFY_PAGES {
        let p = vq
            .query_saved_view_page(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: b_cur,
                    ..Default::default()
                },
                &[],
            )
            .await
            .unwrap();
        before_rerand_rows.extend(p.rows);
        b_cur = p.next_cursor;
    }
    for (i, row) in before_rerand_rows.iter().enumerate() {
        assert_eq!(row.row_id, oracle_sim_row_ids[i]);
    }
    let before_rerand_band_clusters = extract_sim_band_clusters(&before_rerand_rows);
    assert_eq!(
        before_rerand_band_clusters.len(),
        (RERAND_VERIFY_PAGES * DEFAULT_PAGE_SIZE as usize - BIG_CLUSTER_FILES) / 2,
        "pages 1..=6 must span the invariant 132-row cluster PLUS 126 randomized 02-500MB-2GB clusters"
    );
    let proj_before_rerand = node.service.projection_stats();
    assert_eq!(
        proj_before_rerand.full_builds, proj_before_inc.full_builds,
        "syncing Similar across unrelated Work imports must remain incremental (0 full rebuilds)"
    );

    let mut sim_rerand_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut final_persisted_seed = String::new();
    let mut round0_band_clusters: Vec<String> = Vec::new();
    let mut final_rerand_band_clusters: Vec<String> = Vec::new();
    for round in 0..BENCH_ROUNDS {
        let new_seed = format!("e05-persisted-seed-{round:04}");
        let t_rr = Instant::now();
        let mut rec = library
            .view_store()
            .get(saved_similar_id.clone())
            .await
            .unwrap();
        for ord in &mut rec.spec.query.orders {
            if let OrderKind::Random { seed } = &mut ord.kind {
                *seed = new_seed.clone();
            }
        }
        let ver = library.state().await.unwrap().applied_version;
        library
            .view_store()
            .replace(new_id(), Some(ver), rec)
            .await
            .unwrap();
        let rr_p1 = vq
            .query_saved_view_page(saved_similar_id.clone(), ViewQueryRequest::default(), &[])
            .await
            .unwrap();
        sim_rerand_samples.push(elapsed_ms(t_rr));
        assert_eq!(rr_p1.total_rows, SIMILAR_FILES as u64);

        if round == 0 || round == BENCH_ROUNDS - 1 {
            let oracle_rr = build_similar_oracle(&new_seed);
            // Walk sequential pages 1..=6 (384 rows) to verify ACTUAL randomized cluster ordering
            // in the `02-500MB-2GB` band ordinal-for-ordinal against the independent Oracle!
            let mut rr_multi_rows =
                Vec::with_capacity(RERAND_VERIFY_PAGES * DEFAULT_PAGE_SIZE as usize);
            let mut rr_cur = rr_p1.next_cursor.clone();
            rr_multi_rows.extend(rr_p1.rows);
            for _ in 1..RERAND_VERIFY_PAGES {
                let next_p = vq
                    .query_saved_view_page(
                        saved_similar_id.clone(),
                        ViewQueryRequest {
                            cursor: rr_cur,
                            ..Default::default()
                        },
                        &[],
                    )
                    .await
                    .unwrap();
                rr_cur = next_p.next_cursor;
                rr_multi_rows.extend(next_p.rows);
            }
            for (i, row) in rr_multi_rows.iter().enumerate() {
                assert_eq!(
                    row.row_id, oracle_rr[i],
                    "round {round}: persisted re-randomize ordinal mismatch at row {i}"
                );
            }
            let after_band_clusters = extract_sim_band_clusters(&rr_multi_rows);
            assert_eq!(after_band_clusters.len(), before_rerand_band_clusters.len());
            assert_ne!(
                after_band_clusters, before_rerand_band_clusters,
                "round {round}: persisted re-randomize MUST genuinely reorder 02-500MB-2GB clusters"
            );
            if round == 0 {
                round0_band_clusters = after_band_clusters;
            } else {
                assert_ne!(
                    after_band_clusters, round0_band_clusters,
                    "final persisted re-randomize seed MUST reorder 02-500MB-2GB clusters relative to round 0"
                );
                final_rerand_band_clusters = after_band_clusters;
            }

            // Also verify `locate_saved_view_anchor` at deep ordinal `50 * 64` returns the EXACT
            // contiguous randomized cluster window from `oracle_rr` (not merely target existence)!
            let deep_ordinal = 50 * DEFAULT_PAGE_SIZE as usize;
            let deep_target = oracle_rr[deep_ordinal].clone();
            assert_ne!(
                deep_target, oracle_sim_row_ids[deep_ordinal],
                "persisted re-randomize must change cluster order at deep ordinal {deep_ordinal}"
            );
            let deep_page = vq
                .locate_saved_view_anchor(
                    saved_similar_id.clone(),
                    ItemQueryScope::All,
                    ViewAnchor {
                        row_id: deep_target.clone(),
                        last_known_keys: None,
                    },
                    DEFAULT_PAGE_SIZE,
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(deep_page.anchor_exact, Some(true));
            let deep_anchor_idx = deep_page.anchor_index.unwrap();
            assert_eq!(deep_page.rows[deep_anchor_idx].row_id, deep_target);
            let deep_window_start = deep_ordinal - deep_anchor_idx;
            for (i, row) in deep_page.rows.iter().enumerate() {
                assert_eq!(
                    row.row_id,
                    oracle_rr[deep_window_start + i],
                    "round {round}: deep anchor window mismatch at offset {i}"
                );
            }
        }
        final_persisted_seed = new_seed;
    }
    let sim_rerand_p50_ms = percentile_ms(&sim_rerand_samples, 0.50);
    let sim_rerand_p95_ms = percentile_ms(&sim_rerand_samples, 0.95);
    assert!(
        sim_rerand_p95_ms <= 1000.0,
        "E05 gate violated: persisted re-randomize P95 {sim_rerand_p95_ms} ms > 1000 ms"
    );
    let proj_after_rerand = node.service.projection_stats();
    assert_eq!(
        proj_after_rerand.full_builds, proj_before_rerand.full_builds,
        "100 persisted re-randomize saves must NEVER trigger full Similar cluster rebuilds"
    );
    assert!(
        proj_after_rerand.incremental_updates
            >= proj_before_rerand.incremental_updates + BENCH_ROUNDS as u64
    );

    // ========================================================================
    // Benchmark 5: `CatalogSearch/Readiness`, Full Search Warmup & 100-Sample Search P95
    // ========================================================================
    let t_ready = Instant::now();
    let readiness_before = library.catalog().search_readiness().await.unwrap();
    let readiness_ms = elapsed_ms(t_ready);
    assert!(!readiness_before.index_caught_up);

    // Run bounded warmup steps cleanly until `search_readiness()` reports fully caught up!
    let warmup_safety_cap = Duration::from_secs(600);
    let warmup_start = Instant::now();
    let mut warmup_steps = 0u32;
    let mut last_step_ready = false;
    while warmup_start.elapsed() < warmup_safety_cap {
        let step = library.catalog().step_search_warmup().await.unwrap();
        warmup_steps += 1;
        if warmup_steps.is_multiple_of(100) {
            eprintln!(
                "E05 search warmup steps={warmup_steps} elapsed_ms={:.1}",
                elapsed_ms(warmup_start)
            );
        }
        last_step_ready = step.ready;
        if step.ready || !step.progressed {
            break;
        }
        tokio::task::yield_now().await;
    }
    let warmup_elapsed_ms = elapsed_ms(warmup_start);
    let readiness_after = library.catalog().search_readiness().await.unwrap();
    assert!(
        last_step_ready && readiness_after.is_fully_ready(),
        "search warmup must complete cleanly on 1M-item DB (steps={warmup_steps}, elapsed_ms={warmup_elapsed_ms}, readiness={readiness_after:?})"
    );

    let mut search_samples = Vec::with_capacity(BENCH_ROUNDS);
    let mut search_hits_found = 0usize;
    for _ in 0..BENCH_ROUNDS {
        let s = Instant::now();
        let sp = library
            .catalog()
            .search(SearchRequest {
                text: "重庆夜景".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 20,
            })
            .await
            .unwrap();
        search_samples.push(elapsed_ms(s));
        search_hits_found = sp.hits.len();
        assert!(
            sp.hits.iter().any(|h| h.item_id == anchor_work_id),
            "Catalog::search must find anchor work `重庆夜景 Scale Anchor 25000`"
        );
    }
    // Also verify pinyin query hits the exact anchor Work on the 1M-item DB!
    let pinyin_sp = library
        .catalog()
        .search(SearchRequest {
            text: "chongqing".into(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            after: String::new(),
            limit: 20,
        })
        .await
        .unwrap();
    assert!(pinyin_sp.hits.iter().any(|h| h.item_id == anchor_work_id));

    let cache_stats = node.service.cache_stats();
    let proj_stats = node.service.projection_stats();
    assert!(
        cache_stats.hits >= 1_000,
        "100-sample warm pagination must hit version-bound LRU cache (got {cache_stats:?})"
    );

    // ========================================================================
    // Benchmark 6: Fresh `Owner::open_existing` Restart Reload Check (`G02`)
    // ========================================================================
    node.close().await;
    drop(library);
    owner.close().await.unwrap();

    let t_reload = Instant::now();
    let reopened_owner = Owner::open_existing(&url).await.unwrap();
    let reopened_lib = Library::local(reopened_owner.clone(), WORKSPACE);
    let reloaded_rec = reopened_lib
        .view_store()
        .get(saved_similar_id.clone())
        .await
        .unwrap();
    assert!(
        reloaded_rec.spec.query.orders.iter().any(
            |o| matches!(&o.kind, OrderKind::Random { seed } if seed == &final_persisted_seed)
        ),
        "reopened Owner MUST preserve final persisted similar seed `{final_persisted_seed}`"
    );
    let oracle_final_sim = build_similar_oracle(&final_persisted_seed);
    let reloaded_p1 = reopened_lib
        .view_engine()
        .query_view(saved_similar_id.clone(), ViewQueryRequest::default())
        .await
        .unwrap();
    let fresh_reload_ms = elapsed_ms(t_reload);
    // Walk sequential pages 1..=6 after restart to verify the ACTUAL persisted randomized
    // `02-500MB-2GB` cluster sequence survived restart ordinal-for-ordinal!
    let mut reloaded_multi_rows =
        Vec::with_capacity(RERAND_VERIFY_PAGES * DEFAULT_PAGE_SIZE as usize);
    let mut rl_cur = reloaded_p1.next_cursor.clone();
    reloaded_multi_rows.extend(reloaded_p1.rows);
    for _ in 1..RERAND_VERIFY_PAGES {
        let next_p = reopened_lib
            .view_engine()
            .query_view(
                saved_similar_id.clone(),
                ViewQueryRequest {
                    cursor: rl_cur,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        rl_cur = next_p.next_cursor;
        reloaded_multi_rows.extend(next_p.rows);
    }
    for (i, row) in reloaded_multi_rows.iter().enumerate() {
        assert_eq!(
            row.row_id, oracle_final_sim[i],
            "post-restart persisted similar ordinal mismatch at row {i}"
        );
    }
    let reloaded_band_clusters = extract_sim_band_clusters(&reloaded_multi_rows);
    assert_eq!(
        reloaded_band_clusters, final_rerand_band_clusters,
        "reopened Owner MUST preserve exact persisted 02-500MB-2GB cluster order"
    );
    assert_ne!(
        reloaded_band_clusters, before_rerand_band_clusters,
        "reopened Owner cluster order must remain distinct from initial pre-rerandomize order"
    );
    let final_deep_ordinal = 50 * DEFAULT_PAGE_SIZE as usize;
    let final_deep_target = oracle_final_sim[final_deep_ordinal].clone();
    let reloaded_deep = reopened_lib
        .view_engine()
        .locate_anchor(
            &reloaded_rec.spec,
            ItemQueryScope::All,
            ViewAnchor {
                row_id: final_deep_target.clone(),
                last_known_keys: None,
            },
            DEFAULT_PAGE_SIZE,
        )
        .await
        .unwrap();
    assert_eq!(reloaded_deep.anchor_exact, Some(true));
    let reloaded_anchor_idx = reloaded_deep.anchor_index.unwrap();
    assert_eq!(
        reloaded_deep.rows[reloaded_anchor_idx].row_id,
        final_deep_target
    );
    let reloaded_window_start = final_deep_ordinal - reloaded_anchor_idx;
    for (i, row) in reloaded_deep.rows.iter().enumerate() {
        assert_eq!(
            row.row_id,
            oracle_final_sim[reloaded_window_start + i],
            "post-restart deep anchor window mismatch at offset {i}"
        );
    }
    // Keep E02 writes outside every E05 latency sample, including fresh-owner reload.
    Box::pin(concurrent_pages::verify(
        reopened_owner.clone(),
        WORKSPACE,
        scale_works,
        &rated_spec,
        NUM_BULK_ARTIFACTS,
    ))
    .await;
    drop(reopened_lib);
    reopened_owner.close().await.unwrap();

    // Note: All latencies below measure Rust engine + Connect RPC query-to-hydrated-rows latency
    // (excluding UIKit/SwiftUI/DOM cell layout and frame presentation).
    let telemetry: Value = json!({
        "benchmark": "e05_scale_benchmark_1m_items",
        "latency_scope": "engine_rpc_query_to_hydrated_rows_only_excludes_uikit_frame_presentation",
        "dataset": {
            "initial_total_items": state.item_count,
            "works": NUM_WORKS,
            "crdt_works": NUM_CRDT_WORKS,
            "rated_works_initial": NUM_WORKS / 2,
            "artifacts": NUM_ARTIFACTS,
            "files": NUM_FILES,
            "directories": NUM_DIRS,
            "similar_clusters": NUM_CLUSTERS,
            "same_band_clusters": SAME_BAND_CLUSTERS,
            "same_band_name": SIM_SAVINGS_500MB_2GB,
            "big_cluster_files": BIG_CLUSTER_FILES,
            "similar_leaf_rows": SIMILAR_FILES,
            "seed_ms": seed_ms,
            "oracle_build_ms": oracle_ms,
        },
        "rounds": BENCH_ROUNDS,
        "incremental_rounds": INCREMENTAL_ROUNDS,
        "cache_stats": {
            "hits": cache_stats.hits,
            "misses": cache_stats.misses,
            "entries": cache_stats.entries,
            "evictions": cache_stats.evictions,
            "total_rows_final": cache_stats.total_rows,
            "max_total_rows": cache_stats.max_total_rows,
            "over_200k_resident_rows_verified": cache_over_200k.total_rows,
            "over_200k_evictions": cache_over_200k.evictions,
        },
        "projection_stats": {
            "full_builds": proj_stats.full_builds,
            "incremental_updates": proj_stats.incremental_updates,
            "projection_reuses": proj_stats.projection_reuses,
            "incremental_entities_updated": proj_stats.incremental_entities_updated,
            "work_projections": proj_stats.work_projections,
            "similar_projections": proj_stats.similar_projections,
        },
        "recent_imports": {
            "cold_index_and_page1_ms": recent_cold_ms,
            "initial_page_p50_ms": percentile_ms(&recent_init_samples, 0.50),
            "initial_page_p95_ms": percentile_ms(&recent_init_samples, 0.95),
            "pages_2_to_10_avg_p50_ms": percentile_ms(&recent_p10_samples, 0.50),
            "pages_2_to_10_avg_p95_ms": percentile_ms(&recent_p10_samples, 0.95),
            "page_50_p50_ms": percentile_ms(&recent_p50_samples, 0.50),
            "page_50_p95_ms": percentile_ms(&recent_p50_samples, 0.95),
            "page_100_p50_ms": percentile_ms(&recent_p100_samples, 0.50),
            "page_100_p95_ms": percentile_ms(&recent_p100_samples, 0.95),
            "backward_page_p50_ms": percentile_ms(&recent_back_samples, 0.50),
            "backward_page_p95_ms": percentile_ms(&recent_back_samples, 0.95),
            "locate_anchor_p50_ms": percentile_ms(&recent_anchor_samples, 0.50),
            "locate_anchor_p95_ms": percentile_ms(&recent_anchor_samples, 0.95),
            "incremental_post_rating_p50_ms": percentile_ms(&post_rating_recent_samples, 0.50),
            "incremental_post_rating_p95_ms": percentile_ms(&post_rating_recent_samples, 0.95),
            "incremental_post_import_p50_ms": percentile_ms(&post_import_delta_samples, 0.50),
            "incremental_post_import_p95_ms": percentile_ms(&post_import_delta_samples, 0.95),
            "concurrent_scroll_pages": concurrent_pages_scrolled,
            "concurrent_scroll_rows_verified": emitted_rows.len(),
            "concurrent_aborts_relocated": concurrent_aborts_relocated,
            "concurrent_relocated_tail_rows_consumed": relocated_tail_rows_consumed,
        },
        "rated": {
            "cold_sql_pushed_index_and_page1_ms": rated_cold_ms,
            "warm_projection_reuse_ms": rated_warm_projection_reuse_ms,
            "initial_page_p50_ms": percentile_ms(&rated_init_samples, 0.50),
            "initial_page_p95_ms": percentile_ms(&rated_init_samples, 0.95),
            "page_50_p50_ms": percentile_ms(&rated_p50_samples, 0.50),
            "page_50_p95_ms": percentile_ms(&rated_p50_samples, 0.95),
            "page_100_p50_ms": percentile_ms(&rated_p100_samples, 0.50),
            "page_100_p95_ms": percentile_ms(&rated_p100_samples, 0.95),
            "incremental_post_rating_p50_ms": percentile_ms(&post_rating_rated_samples, 0.50),
            "incremental_post_rating_p95_ms": percentile_ms(&post_rating_rated_samples, 0.95),
        },
        "similar": {
            "cold_index_and_page1_ms": sim_cold_ms,
            "initial_page_p50_ms": percentile_ms(&sim_init_samples, 0.50),
            "initial_page_p95_ms": percentile_ms(&sim_init_samples, 0.95),
            "expand_132_cluster_pages_2_3_p50_ms": percentile_ms(&sim_expand_132_samples, 0.50),
            "expand_132_cluster_pages_2_3_p95_ms": percentile_ms(&sim_expand_132_samples, 0.95),
            "same_band_page_50_p50_ms": percentile_ms(&sim_p50_samples, 0.50),
            "same_band_page_50_p95_ms": percentile_ms(&sim_p50_samples, 0.95),
            "same_band_page_100_p50_ms": percentile_ms(&sim_p100_samples, 0.50),
            "same_band_page_100_p95_ms": percentile_ms(&sim_p100_samples, 0.95),
            "backward_page_p50_ms": percentile_ms(&sim_back_samples, 0.50),
            "backward_page_p95_ms": percentile_ms(&sim_back_samples, 0.95),
            "locate_anchor_deep_band_p50_ms": percentile_ms(&sim_anchor_samples, 0.50),
            "locate_anchor_deep_band_p95_ms": percentile_ms(&sim_anchor_samples, 0.95),
            "persisted_re_randomize_p50_ms": sim_rerand_p50_ms,
            "persisted_re_randomize_p95_ms": sim_rerand_p95_ms,
            "rerandomize_verified_band_clusters": final_rerand_band_clusters.len(),
            "rerandomize_band_order_changed": true,
            "fresh_owner_reload_after_rerand_ms": fresh_reload_ms,
            "fresh_reload_band_order_preserved": true,
        },
        "search_readiness": {
            "probe_ms": readiness_ms,
            "warmup_steps": warmup_steps,
            "warmup_elapsed_ms": warmup_elapsed_ms,
            "ready_after_warmup": readiness_after.is_fully_ready(),
            "building_after_warmup": readiness_after.building,
            "search_p50_ms": percentile_ms(&search_samples, 0.50),
            "search_p95_ms": percentile_ms(&search_samples, 0.95),
            "search_hits_found": search_hits_found,
        },
    });
    println!("{}", serde_json::to_string_pretty(&telemetry).unwrap());

    let db_path_copy = db_path.clone();
    drop(dir);
    assert!(
        !Path::new(&db_path_copy).exists(),
        "temporary 1M-item SQLite DB must be deleted on exit"
    );
}
