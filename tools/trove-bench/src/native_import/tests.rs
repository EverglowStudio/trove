#[cfg(target_os = "macos")]
use super::{
    bench::{self, BenchArgs},
    scale_gate::{
        self, GateMetricVerdict, REQUIRED_FIVE_VIEWS, REQUIRED_SECTION_6_6_METRICS,
        ScaleGateFastArgs, ScaleGateFullArgs,
    },
    snapshot::BaselineWorkspace,
};
use super::{
    bundle::BoxError,
    db_stats::{self, DbStatsArgs},
    importer::{self, ImportArgs, TargetArgs},
    preflight::{self, PreflightArgs},
    progress::{
        ProgressEmitter, ProgressSnapshot, monotonic_clock_ms, sanitize_cursor,
        validate_output_paths_disjoint,
    },
    snapshot::{self, BaselineSnapshot},
    views::{IMPORTED_FILE_VIEW_ID, OBJECTS_VIEW_ID, RATED_VIEW_ID},
};
use sea_orm::{ConnectionTrait, Database, DbBackend, Statement};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};
use trove_core::library::{
    ItemQueryScope, Library,
    catalog::search::SearchRequest,
    views::{
        DirectoryKey, ViewEntry, ViewLookupRequest, ViewPageRequest, ViewTarget, presets,
        saved::SavedView,
    },
};
use weft_core::service::Owner;
use weft_storage::items::LocalFileStatus;

struct SyntheticFixture {
    _dir: tempfile::TempDir,
    bundle_path: PathBuf,
    sqlite_path: PathBuf,
    cas_source_dir: PathBuf,
    cas_target_dir: PathBuf,
    state_db_path: PathBuf,
    blob_hashes: BTreeMap<&'static str, (String, u64)>,
}

fn write_cas_blob(root: &Path, payload: &[u8]) -> (String, u64) {
    let hash = blake3::hash(payload).to_hex().to_string();
    let shard = root.join(&hash[0..2]);
    std::fs::create_dir_all(&shard).unwrap();
    std::fs::write(shard.join(&hash), payload).unwrap();
    (hash, payload.len() as u64)
}

async fn create_bundle_schema(db: &sea_orm::DatabaseConnection) -> Result<(), BoxError> {
    let ddls = [
        "CREATE TABLE provider_specs (provider_id TEXT PRIMARY KEY, spec_json TEXT NOT NULL)",
        "CREATE TABLE authors (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, aliases_json TEXT, source_url TEXT, ext_json TEXT)",
        "CREATE TABLE collections (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, source_url TEXT, ext_json TEXT)",
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, translated_name TEXT, ext_json TEXT)",
        "CREATE TABLE works (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, primary_author_key TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, summary TEXT, published_ms INTEGER, published_local TEXT, published_granularity TEXT, source_url TEXT, source_host TEXT, ext_json TEXT)",
        "CREATE TABLE work_bodies (work_id INTEGER PRIMARY KEY, body_text TEXT NOT NULL, content_kind TEXT NOT NULL DEFAULT 'text')",
        "CREATE TABLE artifacts (id INTEGER PRIMARY KEY, work_id INTEGER, source_provider TEXT NOT NULL, import_day TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, original_name TEXT, media_kind TEXT NOT NULL, media_mime TEXT, media_role TEXT NOT NULL DEFAULT 'primary', page_ordinal INTEGER, width INTEGER, height INTEGER, duration_ms INTEGER, first_import_ms INTEGER, latest_import_ms INTEGER, source_url TEXT, source_host TEXT, rating100 INTEGER, collection_name TEXT, ext_json TEXT)",
        "CREATE TABLE files (id INTEGER PRIMARY KEY, artifact_id INTEGER NOT NULL, variant_key TEXT NOT NULL DEFAULT 'original', is_preferred INTEGER NOT NULL DEFAULT 1, media_role TEXT NOT NULL DEFAULT 'primary', media_mime TEXT, original_name TEXT, size_bytes INTEGER NOT NULL, blake3_hex TEXT NOT NULL, sha256_hex TEXT, source_hashes_json TEXT, width INTEGER, height INTEGER, duration_ms INTEGER, ext_json TEXT)",
        "CREATE TABLE source_locations (id INTEGER PRIMARY KEY, artifact_id INTEGER NOT NULL, source_provider TEXT NOT NULL, root_id TEXT NOT NULL, parent_dir TEXT NOT NULL, rel_path TEXT NOT NULL, external_ns TEXT NOT NULL, external_val TEXT NOT NULL)",
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, relation TEXT NOT NULL, from_table TEXT NOT NULL, from_id INTEGER NOT NULL, to_table TEXT NOT NULL, to_id INTEGER NOT NULL, role TEXT, props_json TEXT)",
        "CREATE TABLE ingest_ledger (id INTEGER PRIMARY KEY, provider_id TEXT NOT NULL, account_scope TEXT NOT NULL, target_key TEXT NOT NULL, version_pin TEXT, blake3_hex TEXT NOT NULL, size_bytes INTEGER NOT NULL, external_ns TEXT, external_val TEXT)",
    ];
    for ddl in ddls {
        db.execute_raw(Statement::from_string(DbBackend::Sqlite, ddl))
            .await?;
    }
    Ok(())
}

impl SyntheticFixture {
    async fn build() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let bundle_path = dir.path().join("normalized_bundle.sqlite3");
        let sqlite_path = dir.path().join("target.sqlite");
        let cas_source_dir = dir.path().join("cas-source");
        let cas_target_dir = dir.path().join("cas-target");
        let state_db_path = dir.path().join("import-state.sqlite");
        std::fs::create_dir_all(&cas_source_dir).unwrap();

        let mut blob_hashes = BTreeMap::new();
        for (name, data) in [
            (
                "w1_orig",
                &b"synthetic-provider-a-original-video-stream-bytes"[..],
            ),
            (
                "w1_resized",
                &b"synthetic-provider-a-resized-video-bytes"[..],
            ),
            (
                "w2_orig",
                &b"synthetic-provider-a-local-time-image-bytes"[..],
            ),
            (
                "w3_orig",
                &b"synthetic-provider-b-source-tree-beach-bytes"[..],
            ),
            (
                "w3_resized",
                &b"synthetic-provider-b-source-tree-beach-resized"[..],
            ),
            ("w4_orig", &b"synthetic-local-archive-video-clip-bytes"[..]),
        ] {
            blob_hashes.insert(name, write_cas_blob(&cas_source_dir, data));
        }

        let url = importer::sqlite_rwc_url(&bundle_path).unwrap();
        let db = Database::connect(url).await.unwrap();
        create_bundle_schema(&db).await.unwrap();

        let exec = |sql: &str, vals: Vec<sea_orm::Value>| {
            let stmt = Statement::from_sql_and_values(DbBackend::Sqlite, sql, vals);
            db.execute_raw(stmt)
        };

        // Provider specs (generic synthetic identifiers only).
        let spec_a = serde_json::json!({
            "id": "provider-a",
            "label": "Provider A",
            "short_code": "pa",
            "layout": "creator_works",
            "creator_role": "creator",
            "date_source_label": { "code": "pa", "separator": ".", "max_chars": 18 }
        })
        .to_string();
        let spec_b = serde_json::json!({
            "id": "provider-b",
            "label": "Provider B",
            "short_code": "pb",
            "layout": "source_tree",
            "date_source_label": { "code": "pb", "separator": ".", "max_chars": 18 }
        })
        .to_string();
        exec(
            "INSERT INTO provider_specs (provider_id, spec_json) VALUES (?, ?), (?, ?)",
            vec![
                "provider-a".into(),
                spec_a.into(),
                "provider-b".into(),
                spec_b.into(),
            ],
        )
        .await
        .unwrap();

        // Authors, collections, tags.
        exec(
            "INSERT INTO authors (id, source_provider, external_ns, external_val, title, aliases_json, source_url, ext_json) VALUES (1, 'provider-a', 'provider-a:author', 'creator-alpha', 'creator-alpha', ?, 'https://example.invalid/u/creator-alpha', ?)",
            vec![
                serde_json::json!(["Alpha Studio"]).to_string().into(),
                serde_json::json!({"tier": "verified"}).to_string().into(),
            ],
        )
        .await
        .unwrap();
        exec(
            "INSERT INTO collections (id, source_provider, external_ns, external_val, title, source_url, ext_json) VALUES (1, 'provider-a', 'provider-a:col', 'series-one', 'Series One', 'https://example.invalid/c/series-one', NULL)",
            Vec::new(),
        )
        .await
        .unwrap();
        exec(
            "INSERT INTO tags (id, source_provider, external_ns, external_val, title, translated_name, ext_json) VALUES (1, 'provider-a', 'provider-a:tag', 'landscape', 'landscape', 'Scenic View', NULL)",
            Vec::new(),
        )
        .await
        .unwrap();

        // Works:
        // Work 1: long > 130B title to verify 245B full-title formula + UTC+8 Instant 2026-08-15 14:05 + summary + >2 KiB body.
        // 2026-08-15T06:05:00Z = 1_786_773_900_000 ms => UTC+8 = 2026-08-15 14.05.
        let long_title = "Extended Symphony Panorama Title Beyond Ninety Six Characters Preserved Completely Within The Dynamic Two Hundred Forty Five Byte Budget Alpha";
        assert!(long_title.len() > 130);
        exec(
            "INSERT INTO works (id, source_provider, primary_author_key, external_ns, external_val, title, summary, published_ms, published_local, published_granularity, source_url, source_host, ext_json) VALUES \
             (1, 'provider-a', 'creator-alpha', 'provider-a:work', 'w-001', ?, 'Compact intro with horizon_summary_token for catalog search', 1786773900000, NULL, 'minute', 'https://example.invalid/w/001', 'example.invalid', ?), \
             (2, 'provider-a', 'creator-alpha', 'provider-a:work', 'w-002', 'Local Clock Sketch', NULL, NULL, '2026-09-20 07:45', 'local', NULL, NULL, NULL), \
             (3, 'provider-b', NULL, 'provider-b:work', 'w-003', 'Summer Coast Photo', NULL, 1790812800000, NULL, 'second', NULL, NULL, NULL), \
             (4, 'local', NULL, 'local:work', 'w-004', 'Local Archive Reel', NULL, 1793592000000, NULL, 'second', NULL, NULL, NULL)",
            vec![
                long_title.into(),
                serde_json::json!({"likes": 123, "language": "en"}).to_string().into(),
            ],
        )
        .await
        .unwrap();

        // Work 1 overflow body (> 2 KiB) with searchable tail token.
        let long_body = format!(
            "{} deep_narrative_tail_token",
            "Long narrative chapter describing mountain light and reflections. ".repeat(48)
        );
        assert!(long_body.len() > 2500);
        exec(
            "INSERT INTO work_bodies (work_id, body_text, content_kind) VALUES (1, ?, 'text')",
            vec![long_body.into()],
        )
        .await
        .unwrap();

        // Artifacts across two import days (UTC+8):
        // 2026-12-03T04:00:00Z = 1_796_270_400_000 ms => UTC+8 2026-12-03 12:00
        // 2026-12-01T04:00:00Z = 1_796_097_600_000 ms => UTC+8 2026-12-01 12:00
        exec(
            "INSERT INTO artifacts (id, work_id, source_provider, import_day, external_ns, external_val, title, original_name, media_kind, media_mime, media_role, page_ordinal, width, height, duration_ms, first_import_ms, latest_import_ms, source_url, source_host, rating100, collection_name, ext_json) VALUES \
             (1, 1, 'provider-a', '2026-12-03', 'provider-a:art', 'a-001', 'symphony.mp4', 'symphony.mp4', 'video', 'video/mp4', 'primary', 1, 1920, 1080, 62000, 1796270400000, 1796270400000, NULL, NULL, 90, NULL, NULL), \
             (2, 2, 'provider-a', '2026-12-01', 'provider-a:art', 'a-002', 'sketch.jpg', 'sketch.jpg', 'image', 'image/jpeg', 'primary', 1, 1200, 900, NULL, 1796097600000, 1796097600000, NULL, NULL, NULL, NULL, NULL), \
             (3, 3, 'provider-b', '2026-12-03', 'provider-b:art', 'a-003', 'beach.jpg', 'beach.jpg', 'image', 'image/jpeg', 'primary', 1, 1600, 1200, NULL, 1796270400000, 1796270400000, NULL, NULL, NULL, NULL, NULL), \
             (4, 4, 'local', '2026-12-01', 'local:art', 'a-004', 'local-clip.mp4', 'local-clip.mp4', 'video', 'video/mp4', 'primary', 1, 1280, 720, 15000, 1796097600000, 1796097600000, NULL, NULL, 75, NULL, NULL)",
            Vec::new(),
        )
        .await
        .unwrap();

        // Files:
        // - Artifact 1 has preferred `original` (primary) and non-preferred `resized` (preview).
        // - Artifact 3 (SourceTree) has BOTH preferred `original` and non-preferred `resized` (both primary)
        //   to verify LocationTree picks ONLY the preferred variant!
        let (h1o, s1o) = &blob_hashes["w1_orig"];
        let (h1r, s1r) = &blob_hashes["w1_resized"];
        let (h2, s2) = &blob_hashes["w2_orig"];
        let (h3o, s3o) = &blob_hashes["w3_orig"];
        let (h3r, s3r) = &blob_hashes["w3_resized"];
        let (h4, s4) = &blob_hashes["w4_orig"];
        exec(
            "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, media_mime, original_name, size_bytes, blake3_hex, sha256_hex, source_hashes_json, width, height, duration_ms, ext_json) VALUES \
             (1, 1, 'original', 1, 'primary', 'video/mp4', 'symphony.mp4', ?, ?, NULL, NULL, 1920, 1080, 62000, NULL), \
             (2, 1, 'resized', 0, 'preview', 'video/mp4', 'symphony-720p.mp4', ?, ?, NULL, NULL, 1280, 720, 62000, NULL), \
             (3, 2, 'original', 1, 'primary', 'image/jpeg', 'sketch.jpg', ?, ?, NULL, NULL, 1200, 900, NULL, NULL), \
             (4, 3, 'original', 1, 'primary', 'image/jpeg', 'beach.jpg', ?, ?, NULL, NULL, 1600, 1200, NULL, NULL), \
             (5, 3, 'resized', 0, 'primary', 'image/webp', 'beach-small.webp', ?, ?, NULL, NULL, 800, 600, NULL, NULL), \
             (6, 4, 'original', 1, 'primary', 'video/mp4', 'local-clip.mp4', ?, ?, NULL, NULL, 1280, 720, 15000, NULL)",
            vec![
                (*s1o as i64).into(),
                h1o.clone().into(),
                (*s1r as i64).into(),
                h1r.clone().into(),
                (*s2 as i64).into(),
                h2.clone().into(),
                (*s3o as i64).into(),
                h3o.clone().into(),
                (*s3r as i64).into(),
                h3r.clone().into(),
                (*s4 as i64).into(),
                h4.clone().into(),
            ],
        )
        .await
        .unwrap();

        // Source locations for SourceTree provider-b and built-in local.
        exec(
            "INSERT INTO source_locations (id, artifact_id, source_provider, root_id, parent_dir, rel_path, external_ns, external_val) VALUES \
             (1, 3, 'provider-b', 'root-b', 'albums/summer', 'albums/summer/beach.jpg', 'provider-b:loc', 'loc-003'), \
             (2, 4, 'local', 'root-local', 'archive/2026', 'archive/2026/local-clip.mp4', 'local:loc', 'loc-004')",
            Vec::new(),
        )
        .await
        .unwrap();

        // Edges exercising all documented relation types and direction normalization.
        exec(
            "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role, props_json) VALUES \
             (1, 'trove:authored_by', 'works', 1, 'authors', 1, NULL, NULL), \
             (2, 'trove:authored_by', 'works', 2, 'authors', 1, 'creator', NULL), \
             (3, 'trove:in_collection', 'works', 1, 'collections', 1, NULL, NULL), \
             (4, 'trove:tagged', 'works', 1, 'tags', 1, NULL, NULL), \
             (5, 'trove:related_to', 'works', 1, 'works', 2, NULL, NULL), \
             (6, 'trove:reply_to', 'works', 2, 'works', 1, NULL, NULL), \
             (7, 'trove:thumbnail_of', 'artifacts', 2, 'artifacts', 1, NULL, NULL), \
             (8, 'trove:subtitle_of', 'artifacts', 3, 'artifacts', 1, NULL, NULL)",
            Vec::new(),
        )
        .await
        .unwrap();

        exec(
            "INSERT INTO ingest_ledger (id, provider_id, account_scope, target_key, version_pin, blake3_hex, size_bytes, external_ns, external_val) VALUES \
             (1, 'provider-a', 'acct-default', 'w-001/a-001', 'v1', ?, ?, 'provider-a:art', 'a-001')",
            vec![h1o.clone().into(), (*s1o as i64).into()],
        )
        .await
        .unwrap();

        db.close().await.unwrap();
        Self {
            _dir: dir,
            bundle_path,
            sqlite_path,
            cas_source_dir,
            cas_target_dir,
            state_db_path,
            blob_hashes,
        }
    }

    fn import_args(&self, save_views: bool) -> ImportArgs {
        ImportArgs {
            bundle: self.bundle_path.clone(),
            target: TargetArgs {
                target_sqlite: Some(self.sqlite_path.clone()),
                target_postgres: None,
            },
            cas_target_root: Some(self.cas_target_dir.clone()),
            cas_source_roots: vec![self.cas_source_dir.clone()],
            register_ready: true,
            batch_size: 4,
            checkpoint_every: 2,
            save_views,
            views_only: false,
            space_id: Some("native-import-test".into()),
            profile_name: Some("synthetic-vnext".into()),
            state_db: Some(self.state_db_path.clone()),
            skip_search_rebuild: false,
            json_report: None,
            progress_file: None,
        }
    }
}

async fn saved_view_map(library: &Library) -> BTreeMap<String, SavedView> {
    let saved = library.saved_views();
    let page = saved.list(String::new(), 128).await.unwrap();
    page.entries
        .into_iter()
        .map(|v| (v.definition.identity.id.clone(), v))
        .collect()
}

async fn list_saved_dir(
    library: &Library,
    view_item_id: &str,
    dir: &DirectoryKey,
) -> Vec<ViewEntry> {
    let saved = library.saved_views();
    let plan = saved.open(view_item_id.to_owned()).await.unwrap();
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = saved
            .page(
                view_item_id.to_owned(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: dir.clone(),
                    generation: Some(plan.generation.clone()),
                    after: after.clone(),
                    limit: 64,
                },
            )
            .await
            .unwrap();
        out.extend(page.entries);
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    out
}

async fn descend_saved(library: &Library, view_item_id: &str, path: &[&str]) -> DirectoryKey {
    let saved = library.saved_views();
    let plan = saved.open(view_item_id.to_owned()).await.unwrap();
    let mut dir = plan.root.clone();
    for component in path {
        let found = saved
            .lookup(
                view_item_id.to_owned(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: dir,
                    generation: plan.generation.clone(),
                    name: (*component).to_owned(),
                },
            )
            .await
            .unwrap()
            .entry
            .unwrap_or_else(|| panic!("missing component {component:?} in path {path:?}"));
        let ViewTarget::Directory { key } = found.target else {
            panic!("expected directory at {component:?}");
        };
        dir = key;
    }
    dir
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_bundle_import_views_cas_ready_resume_and_search() {
    Box::pin(full_bundle_import_views_cas_ready_resume_and_search_inner()).await;
}

async fn full_bundle_import_views_cas_ready_resume_and_search_inner() {
    let fx = SyntheticFixture::build().await;
    let report_path = fx._dir.path().join("import-report.json");
    let mut args = fx.import_args(true);
    args.json_report = Some(report_path.clone());

    let report = importer::run(args.clone()).await.unwrap();
    assert!(report_path.is_file());
    assert_eq!(report.space_id, "native-import-test");
    assert_eq!(report.profile_name.as_deref(), Some("synthetic-vnext"));
    assert_eq!(report.counts.provider_specs, 2);
    assert_eq!(report.counts.authors, 1);
    assert_eq!(report.counts.collections, 1);
    assert_eq!(report.counts.tags, 1);
    assert_eq!(report.counts.works, 4);
    assert_eq!(report.counts.work_bodies, 1);
    assert_eq!(report.counts.artifacts, 4);
    assert_eq!(report.counts.files, 6);
    assert_eq!(report.counts.source_locations, 2);
    assert_eq!(report.counts.edges, 8);
    assert_eq!(report.counts.ingest_ledger_rows, 1);
    assert!(report.wal_checkpoints >= 1);
    assert_eq!(report.cas.unique_blobs, 6);
    assert_eq!(report.cas.linked + report.cas.copied_fallback, 6);
    assert_eq!(report.cas.missing_source, 0);
    assert_eq!(report.cas.ready_registered, 6);
    assert_eq!(
        report
            .views
            .iter()
            .map(|v| v.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "date-type",
            "native",
            "imported-file",
            "_objects",
            "rated",
            "recently-deleted"
        ]
    );

    // Re-running import against the same DB + state DB is idempotent (zero duplicate writes).
    let replay = importer::run(fx.import_args(true)).await.unwrap();
    assert_eq!(replay.counts.works, 0);
    assert_eq!(replay.counts.artifacts, 0);
    assert_eq!(replay.counts.files, 0);
    assert_eq!(replay.counts.edges, 0);
    assert!(replay.counts.skipped_existing >= 21);
    assert_eq!(replay.cas.already_present, 6);
    assert_eq!(replay.cas.ready_already_set, 6);
    assert!(
        replay
            .views
            .iter()
            .filter(|v| v.kind == "saved_view")
            .all(|v| v.action == "unchanged")
    );

    // `--views-only` cleanly re-checks views without importing rows.
    let mut views_only = fx.import_args(false);
    views_only.views_only = true;
    let vo_report = importer::run(views_only).await.unwrap();
    assert!(vo_report.views_only);
    assert_eq!(vo_report.views.len(), 6);

    // Open target library and verify EVERY view, Ready state, and trove_search!
    let sqlite_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
    let owner = Owner::open_existing(&sqlite_url).await.unwrap();
    let library = Library::local(owner.clone(), "native-import-test");
    let views = saved_view_map(&library).await;

    // 1. Verify `date-type`: mtime_ns ordering, UTC+8 [yy-mm-dd HH.MM], LocalDateTime literal, 245B full-title, preferred variant.
    let dt_id = &views[presets::DATE_TYPE_VIEW].item_id;
    let dt_plan = library.saved_views().open(dt_id.clone()).await.unwrap();
    let dt_days = list_saved_dir(&library, dt_id, &dt_plan.root).await;
    let day_mtimes: BTreeMap<String, i64> = dt_days
        .iter()
        .map(|e| (e.name.clone(), e.mtime_ns.expect("date dir mtime_ns")))
        .collect();
    assert!(day_mtimes.contains_key("2026-12-03"));
    assert!(day_mtimes.contains_key("2026-12-01"));
    assert!(day_mtimes["2026-12-03"] > day_mtimes["2026-12-01"]);

    let dec03_video = descend_saved(&library, dt_id, &["2026-12-03", "video"]).await;
    let dec03_videos = list_saved_dir(&library, dt_id, &dec03_video).await;
    assert_eq!(dec03_videos.len(), 1);
    let w1_entry = &dec03_videos[0];
    assert!(
        w1_entry
            .name
            .starts_with("pa.creator-alpha [26-08-15 14.05] "),
        "expected UTC+8 date-type formula, got: {}",
        w1_entry.name
    );
    assert!(
        w1_entry.name.len() > 130 && w1_entry.name.len() <= 255,
        "expected full title preserved within 245B/255B budget, got len={} name={}",
        w1_entry.name.len(),
        w1_entry.name
    );
    assert!(w1_entry.name.ends_with(".mp4"));
    // Must pick the preferred `original` variant, NOT `resized`.
    let ViewTarget::File { item: w1_file } = &w1_entry.target else {
        panic!("expected File target for Work 1 in date-type");
    };
    assert_eq!(
        w1_file.file.as_ref().unwrap().hash,
        fx.blob_hashes["w1_orig"].0
    );

    // LocalDateTime preserves literal `07.45` without +8h shift.
    let dec01_other = descend_saved(&library, dt_id, &["2026-12-01", "other"]).await;
    let dec01_others = list_saved_dir(&library, dt_id, &dec01_other).await;
    assert_eq!(dec01_others.len(), 1);
    assert!(
        dec01_others[0]
            .name
            .starts_with("pa.creator-alpha [26-09-20 07.45] "),
        "expected literal LocalDateTime without TZ shift, got: {}",
        dec01_others[0].name
    );

    // Local SourceTree file renders `lc.archive` source label in date-type.
    let dec01_video = descend_saved(&library, dt_id, &["2026-12-01", "video"]).await;
    let dec01_videos = list_saved_dir(&library, dt_id, &dec01_video).await;
    assert_eq!(dec01_videos.len(), 1);
    assert!(
        dec01_videos[0].name.starts_with("lc.archive "),
        "expected lc.<top_dir> source label, got: {}",
        dec01_videos[0].name
    );

    // 2. Verify `native`: Provider A (CreatorWorks), Provider B (SourceTree), local (SourceTree).
    let nv_id = &views[presets::NATIVE_VIEW].item_id;
    let nv_plan = library.saved_views().open(nv_id.clone()).await.unwrap();
    let nv_roots: BTreeSet<String> = list_saved_dir(&library, nv_id, &nv_plan.root)
        .await
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert!(
        nv_roots.contains("Provider A"),
        "native roots: {nv_roots:?}"
    );
    assert!(
        nv_roots.contains("Provider B"),
        "native roots: {nv_roots:?}"
    );
    assert!(nv_roots.contains("local"), "native roots: {nv_roots:?}");

    let pa_creator = descend_saved(&library, nv_id, &["Provider A", "creator-alpha"]).await;
    let pa_works = list_saved_dir(&library, nv_id, &pa_creator).await;
    assert_eq!(pa_works.len(), 2);

    let pb_summer = descend_saved(&library, nv_id, &["Provider B", "albums", "summer"]).await;
    let pb_files = list_saved_dir(&library, nv_id, &pb_summer).await;
    assert_eq!(pb_files.len(), 1);
    assert_eq!(pb_files[0].name, "beach.jpg");
    // LocationTree must resolve strictly the preferred `original` variant, NOT `resized`.
    let ViewTarget::File { item: pb_file } = &pb_files[0].target else {
        panic!("expected File target for beach.jpg");
    };
    assert_eq!(
        pb_file.file.as_ref().unwrap().hash,
        fx.blob_hashes["w3_orig"].0
    );

    let local_2026 = descend_saved(&library, nv_id, &["local", "archive", "2026"]).await;
    let local_files = list_saved_dir(&library, nv_id, &local_2026).await;
    assert_eq!(local_files.len(), 1);
    assert_eq!(local_files[0].name, "local-clip.mp4");

    // 3. Verify `imported-file` LocationTree.
    let imp_id = &views[IMPORTED_FILE_VIEW_ID].item_id;
    let imp_summer = descend_saved(&library, imp_id, &["albums", "summer"]).await;
    let imp_summer_files = list_saved_dir(&library, imp_id, &imp_summer).await;
    assert_eq!(imp_summer_files.len(), 1);
    assert_eq!(imp_summer_files[0].name, "beach.jpg");

    let imp_archive = descend_saved(&library, imp_id, &["archive", "2026"]).await;
    let imp_archive_files = list_saved_dir(&library, imp_id, &imp_archive).await;
    assert_eq!(imp_archive_files.len(), 1);
    assert_eq!(imp_archive_files[0].name, "local-clip.mp4");

    // 4. Verify `_objects` contains ALL 6 distinct `trove:file` objects (including both variants).
    let obj_id = &views[OBJECTS_VIEW_ID].item_id;
    let obj_plan = library.saved_views().open(obj_id.clone()).await.unwrap();
    let obj_entries = list_saved_dir(&library, obj_id, &obj_plan.root).await;
    assert_eq!(obj_entries.len(), 6);
    let obj_hashes: BTreeSet<String> = obj_entries.iter().map(|e| e.name.clone()).collect();
    for (hash, _) in fx.blob_hashes.values() {
        assert!(obj_hashes.contains(hash), "missing {hash} in _objects");
    }

    // 5. Verify `rated` includes only rated works (Work 1 & Work 4).
    let rated_id = &views[RATED_VIEW_ID].item_id;
    let rated_plan = library.saved_views().open(rated_id.clone()).await.unwrap();
    let rated_entries = list_saved_dir(&library, rated_id, &rated_plan.root).await;
    assert_eq!(rated_entries.len(), 2);

    // 6. Verify LocalFileStatus::Ready was recorded on the File item.
    let space = library.space();
    let check_file_id = w1_file.id.clone();
    let expected_size = fx.blob_hashes["w1_orig"].1;
    let file_state = owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .item_local_file(&space, &check_file_id)
                    .await
                    .map_err(|_| weft_core::ConnectError::internal("file state"))
            })
        })
        .await
        .unwrap()
        .expect("LocalFileState recorded");
    assert_eq!(file_state.status, LocalFileStatus::Ready);
    assert_eq!(file_state.verified_bytes, expected_size);

    // 7. Verify `trove_search` hits title, summary, >2 KiB work_body, source_location, and tag alias.
    for (label, query) in [
        ("title", "Panorama"),
        ("summary", "horizon_summary_token"),
        ("work_body", "deep_narrative_tail_token"),
        ("source_location", "albums/summer/beach.jpg"),
        ("tag_alias", "Scenic View"),
    ] {
        let res = library
            .catalog()
            .search(SearchRequest {
                text: query.into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 20,
            })
            .await
            .unwrap();
        assert!(
            res.total >= 1 && !res.hits.is_empty(),
            "trove_search expected >= 1 hit for {label} ({query:?}), got {res:?}"
        );
    }

    owner.close().await.unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn bench_read_only_and_mutate_live_verify_refresh_hotswap_and_unchanged() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::spawn(bench_read_only_and_mutate_live_verify_refresh_hotswap_and_unchanged_inner())
            .await
            .unwrap();
    });
}

#[cfg(target_os = "macos")]
async fn bench_read_only_and_mutate_live_verify_refresh_hotswap_and_unchanged_inner() {
    let fx = SyntheticFixture::build().await;
    importer::run(fx.import_args(true)).await.unwrap();

    // Capture change_head before read-only benchmark.
    let sqlite_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
    let owner = Owner::open_existing(&sqlite_url).await.unwrap();
    let head_before = Library::local(owner.clone(), "native-import-test")
        .state()
        .await
        .unwrap()
        .change_head;
    owner.close().await.unwrap();

    // 1. Read-only benchmark mode (must NOT mutate target SQLite).
    let ro = bench::run(BenchArgs {
        target_sqlite: fx.sqlite_path.clone(),
        cas_root: Some(fx.cas_target_dir.clone()),
        space_id: Some("native-import-test".into()),
        flat_dir: None,
        nested_dir: None,
        search_query: Some("deep_narrative_tail_token".into()),
        mutate_live: false,
        live_batch_size: 8,
        lookup_samples: 32,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert!(ro.date_type.newest_date_has_highest_mtime_ns);
    assert_eq!(ro.date_type.date_mtimes.len(), 2);
    assert!(ro.date_type.file_count >= 4);
    assert_eq!(ro.native.file_count, 4);
    assert!(ro.hot_lookup.samples > 0);
    assert!(ro.hot_getattr.samples > 0);
    assert!(ro.cold_flat_dir.is_some());
    assert!(ro.cold_nested_dir.is_some());
    assert!(ro.search.total_hits >= 1);
    assert!(ro.live_mutations.is_none());

    let owner = Owner::open_existing(&sqlite_url).await.unwrap();
    let head_after_ro = Library::local(owner.clone(), "native-import-test")
        .state()
        .await
        .unwrap()
        .change_head;
    owner.close().await.unwrap();
    assert_eq!(
        head_before, head_after_ro,
        "read-only bench must not mutate target SQLite"
    );

    // 2. Live-mutation benchmark mode: Partial refresh on BOTH date-type & native,
    //    global rule hot-swap with zero CRDT writes, and pure ext/summary/work_body Unchanged.
    let report_path = fx._dir.path().join("bench-live-report.json");
    let live = bench::run(BenchArgs {
        target_sqlite: fx.sqlite_path.clone(),
        cas_root: Some(fx.cas_target_dir.clone()),
        space_id: Some("native-import-test".into()),
        flat_dir: None,
        nested_dir: None,
        search_query: Some("Panorama".into()),
        mutate_live: true,
        live_batch_size: 8,
        lookup_samples: 32,
        json_report: Some(report_path.clone()),
        progress_file: None,
    })
    .await
    .unwrap();
    assert!(report_path.is_file());
    let lm = live.live_mutations.expect("live_mutations present");
    assert_eq!(lm.live_refresh.batch_items, 8);
    assert!(lm.live_refresh.date_type_is_partial);
    assert!(lm.live_refresh.native_is_partial);
    assert!(lm.live_refresh.new_entry_visible_in_date_type);
    assert!(lm.live_refresh.new_entry_visible_in_native);
    assert!(lm.rule_hot_swap.zero_crdt_writes);
    assert_eq!(
        lm.rule_hot_swap.change_head_before,
        lm.rule_hot_swap.change_head_after
    );
    assert!(lm.rule_hot_swap.digest_changed);
    assert!(lm.rule_hot_swap.new_name_visible);
    assert!(lm.rule_hot_swap.old_name_absent);
    assert!(lm.ext_enrichment.date_type_unchanged);
    assert!(lm.ext_enrichment.native_unchanged);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_duplicate_artifact_variant_key_and_oversized_ext() {
    // Case A: duplicate (artifact_id, variant_key) fails loudly to enforce 1-to-1 trove:file ownership.
    let dir = tempfile::tempdir().unwrap();
    let bundle_dup = dir.path().join("dup.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_dup).unwrap())
        .await
        .unwrap();
    create_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'pa:w', 'w1', 'Dup Test')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind) VALUES (1, 1, 'provider-a', 'pa:a', 'a1', 'a1.jpg', 'image')",
    ))
    .await
    .unwrap();
    let hash_a = blake3::hash(b"dup-a").to_hex().to_string();
    let hash_b = blake3::hash(b"dup-b").to_hex().to_string();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', 5, ?), \
         (2, 1, 'original', 0, 'primary', 5, ?)",
        vec![hash_a.into(), hash_b.into()],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let err = importer::run(ImportArgs {
        bundle: bundle_dup,
        target: TargetArgs {
            target_sqlite: Some(dir.path().join("dup-target.sqlite")),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        space_id: Some("dup-test".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("1-to-1"),
        "expected 1-to-1 ownership error, got: {err}"
    );

    // Case B: ext_json exceeding 4 KiB is rejected before writing.
    let bundle_ext = dir.path().join("oversized-ext.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_ext).unwrap())
        .await
        .unwrap();
    create_bundle_schema(&db).await.unwrap();
    let huge_ext = serde_json::json!({ "blob": "x".repeat(4200) }).to_string();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, ext_json) VALUES (1, 'provider-a', 'pa:w', 'w1', 'Big Ext', ?)",
        vec![huge_ext.into()],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let err = importer::run(ImportArgs {
        bundle: bundle_ext,
        target: TargetArgs {
            target_sqlite: Some(dir.path().join("ext-target.sqlite")),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        space_id: Some("ext-test".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("4 KiB"),
        "expected 4 KiB ext cap error, got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saves_and_replaces_daily_views_with_25_providers() {
    let dir = tempfile::tempdir().unwrap();
    let bundle_path = dir.path().join("providers-25.sqlite3");
    let sqlite_path = dir.path().join("providers-25-target.sqlite");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_bundle_schema(&db).await.unwrap();
    for i in 0..25usize {
        let id = format!("provider-{i:02}");
        let layout = match i % 3 {
            0 => "creator_works",
            1 => "channel_date_flat",
            _ => "source_tree",
        };
        let spec = serde_json::json!({
            "id": id,
            "label": format!("Provider {i:02}"),
            "short_code": format!("p{i:02}"),
            "creator_role": if i % 2 == 0 { Some("uploader") } else { None },
            "layout": layout,
            "group_as_work_in_date_type": i < 8,
            "date_keep_videos_flat": i == 4,
            "date_creator_split_at": (i == 3).then_some(500),
            "date_source_label": if i < 16 {
                serde_json::json!({"separator": ".", "max_chars": 18})
            } else {
                serde_json::Value::Null
            },
        });
        db.execute_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "INSERT INTO provider_specs (provider_id, spec_json) VALUES (?, ?)",
            vec![id.into(), spec.to_string().into()],
        ))
        .await
        .unwrap();
    }
    db.close().await.unwrap();

    let first = importer::run(ImportArgs {
        bundle: bundle_path.clone(),
        target: TargetArgs {
            target_sqlite: Some(sqlite_path.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: true,
        views_only: true,
        space_id: Some("providers-25-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(first.counts.provider_specs, 25);
    assert_eq!(first.views.len(), 6);
    assert!(
        first
            .views
            .iter()
            .filter(|v| v.kind == "saved_view")
            .all(|v| v.action == "created")
    );

    let second = importer::run(ImportArgs {
        bundle: bundle_path.clone(),
        target: TargetArgs {
            target_sqlite: Some(sqlite_path.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: true,
        views_only: true,
        space_id: Some("providers-25-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert!(
        second
            .views
            .iter()
            .filter(|v| v.kind == "saved_view")
            .all(|v| v.action == "unchanged")
    );

    // Mutate one provider's short_code and verify `--views-only` replaces date-type & native in place.
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    let updated_spec = serde_json::json!({
        "id": "provider-00",
        "label": "Provider 00",
        "short_code": "p00v2",
        "creator_role": "uploader",
        "layout": "creator_works",
        "group_as_work_in_date_type": true,
        "date_keep_videos_flat": false,
        "date_source_label": {"separator": ".", "max_chars": 18},
    });
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "UPDATE provider_specs SET spec_json = ? WHERE provider_id = 'provider-00'",
        vec![updated_spec.to_string().into()],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let third = importer::run(ImportArgs {
        bundle: bundle_path,
        target: TargetArgs {
            target_sqlite: Some(sqlite_path.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: true,
        views_only: true,
        space_id: Some("providers-25-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    for v in &third.views {
        match v.name.as_str() {
            "date-type" | "native" => assert_eq!(v.action, "replaced"),
            "imported-file" | "_objects" | "rated" => assert_eq!(v.action, "unchanged"),
            "recently-deleted" => assert_eq!(v.action, "host_managed"),
            other => panic!("unexpected daily view {other}"),
        }
    }

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&sqlite_path).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "providers-25-space");
    let saved = library.saved_views();
    for v in &third.views {
        if v.name == "date-type" || v.name == "native" {
            let plan = saved
                .open(v.item_id.clone().expect("saved view item_id"))
                .await
                .unwrap();
            assert_eq!(plan.definition.providers.len(), 25);
            assert_eq!(
                plan.definition.providers[0].short_code.as_deref(),
                Some("p00v2")
            );
        }
    }
    owner.close().await.unwrap();
}

fn file_fingerprint(path: &Path) -> Option<(u64, std::time::SystemTime, String)> {
    let meta = std::fs::metadata(path).ok()?;
    let bytes = std::fs::read(path).ok()?;
    let hash = blake3::hash(&bytes).to_hex().to_string();
    Some((meta.len(), meta.modified().ok()?, hash))
}

fn dir_file_fingerprints(root: &Path) -> BTreeMap<PathBuf, (u64, String)> {
    let mut out = BTreeMap::new();
    if !root.is_dir() {
        return out;
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                let bytes = std::fs::read(&path).unwrap();
                let rel = path.strip_prefix(root).unwrap().to_path_buf();
                out.insert(rel, (meta.len(), blake3::hash(&bytes).to_hex().to_string()));
            }
        }
    }
    out
}

#[test]
fn snapshot_readonly_sees_wal_only_commit_without_modifying_source_and_errors_when_missing() {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("live-source.sqlite");
    let wal_path = dir.path().join("live-source.sqlite-wal");
    let snap_path = dir.path().join("snapshot.sqlite");

    // 1. Create a WAL-mode source DB with autocheckpoint disabled and commit baseline row.
    let writer = rusqlite::Connection::open(&src_path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);
             INSERT INTO kv VALUES ('base', 'in-main-file');
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();

    // 2. Hold an active read transaction on a second connection so checkpoint cannot advance,
    //    then commit a WAL-only sentinel row via writer.
    let reader = rusqlite::Connection::open_with_flags(
        &src_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    reader.execute_batch("BEGIN;").unwrap();
    let base_val: String = reader
        .query_row("SELECT v FROM kv WHERE k = 'base'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(base_val, "in-main-file");

    let wal_sentinel = "wal_only_committed_sentinel_20261207";
    writer
        .execute(
            "INSERT INTO kv (k, v) VALUES ('wal_only', ?1)",
            [wal_sentinel],
        )
        .unwrap();

    // Verify sentinel is ONLY in `-wal`, NOT yet checkpointed into the main DB file!
    assert!(wal_path.is_file() && std::fs::metadata(&wal_path).unwrap().len() > 0);
    let main_raw = std::fs::read(&src_path).unwrap();
    assert!(
        !main_raw
            .windows(wal_sentinel.len())
            .any(|w| w == wal_sentinel.as_bytes()),
        "test setup invariant: sentinel must reside only in WAL before snapshot"
    );

    let main_before = file_fingerprint(&src_path).unwrap();
    let wal_before = file_fingerprint(&wal_path).unwrap();

    // 3. Run read-only online backup snapshot while concurrent reader & writer stay open.
    let meta = snapshot::snapshot_sqlite_readonly(&src_path, &snap_path, None).unwrap();
    assert!(meta.pages_copied > 0);

    // (a) Source DB main file and WAL file must be completely untouched (size, mtime, exact bytes).
    let main_after = file_fingerprint(&src_path).unwrap();
    let wal_after = file_fingerprint(&wal_path).unwrap();
    assert_eq!(
        main_before, main_after,
        "source main DB must not be modified"
    );
    assert_eq!(
        wal_before, wal_after,
        "source WAL file must not be modified"
    );

    // (b) Snapshot MUST see both the base row and the WAL-only committed row.
    let snap_conn = rusqlite::Connection::open_with_flags(
        &snap_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let snap_base: String = snap_conn
        .query_row("SELECT v FROM kv WHERE k = 'base'", [], |r| r.get(0))
        .unwrap();
    let snap_wal: String = snap_conn
        .query_row("SELECT v FROM kv WHERE k = 'wal_only'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(snap_base, "in-main-file");
    assert_eq!(snap_wal, wal_sentinel);

    drop(snap_conn);
    let _ = reader.execute_batch("ROLLBACK;");
    drop(reader);
    drop(writer);

    // (c) Missing source DB must fail explicitly and must NEVER create the missing file.
    let missing_path = dir.path().join("does-not-exist.sqlite");
    let err = snapshot::snapshot_sqlite_readonly(
        &missing_path,
        &dir.path().join("missing-snap.sqlite"),
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("missing") || err.to_string().contains("inaccessible"),
        "expected clear missing-source error, got: {err}"
    );
    assert!(
        !missing_path.exists(),
        "snapshot_sqlite_readonly must never create missing source DB"
    );
}

#[test]
fn progress_emitter_atomic_write_schema_and_secret_redaction() {
    // 1. Strict allowlist redaction for DSNs, nested URI prefixes, credentials, unknown kv/colon pairs, and unbounded strings.
    let sentinel_pw = "S3cr3tP@ssw0rdSentinel99";
    let sentinel_tok = "tok_live_abc123xyz987";
    let dsn = format!("postgres://trove_admin:{sentinel_pw}@10.0.0.42:5432/trove?sslmode=require");
    let sanitized_dsn = sanitize_cursor(&dsn);
    assert!(
        !sanitized_dsn.contains(sentinel_pw),
        "leaked password: {sanitized_dsn}"
    );
    assert!(
        !sanitized_dsn.contains("10.0.0.42"),
        "leaked host: {sanitized_dsn}"
    );
    assert_eq!(sanitized_dsn, "[redacted]");

    let nested_uri = format!("prefix:postgres://user:{sentinel_pw}@db.local/app");
    let sanitized_nested = sanitize_cursor(&nested_uri);
    assert!(!sanitized_nested.contains(sentinel_pw));
    assert!(!sanitized_nested.contains("db.local"));
    assert_eq!(sanitized_nested, "[redacted]");

    let kv_secret = format!(
        "phase=sync password={sentinel_pw} Bearer {sentinel_tok} query?sig=deadbeef&token={sentinel_tok} page=3 admin:rawsecret"
    );
    let sanitized_kv = sanitize_cursor(&kv_secret);
    assert!(
        !sanitized_kv.contains(sentinel_pw),
        "leaked password: {sanitized_kv}"
    );
    assert!(
        !sanitized_kv.contains(sentinel_tok),
        "leaked token: {sanitized_kv}"
    );
    assert!(
        !sanitized_kv.contains("deadbeef"),
        "leaked sig: {sanitized_kv}"
    );
    assert!(
        !sanitized_kv.contains("rawsecret"),
        "leaked unknown colon pair: {sanitized_kv}"
    );
    assert!(
        sanitized_kv.contains("phase=sync"),
        "safe kv should remain: {sanitized_kv}"
    );
    assert!(
        sanitized_kv.contains("page=3"),
        "safe kv should remain: {sanitized_kv}"
    );

    let bare_authority = format!("admin:{sentinel_pw}@db.internal:5432");
    let sanitized_auth = sanitize_cursor(&bare_authority);
    assert!(
        !sanitized_auth.contains(sentinel_pw),
        "leaked authority password: {sanitized_auth}"
    );

    let long_raw = format!("cursor:{}", "a".repeat(500));
    let bounded = sanitize_cursor(&long_raw);
    assert!(
        bounded.len() <= 128,
        "cursor exceeded 128B cap: len={}",
        bounded.len()
    );
    assert!(bounded.ends_with("..."));

    // 2. Atomic write, OS CLOCK_MONOTONIC alignment, required JSON schema fields, and zero temp leftovers.
    let dir = tempfile::tempdir().unwrap();
    let progress_path = dir.path().join("sub/progress.json");
    let fake_db = dir.path().join("watched.sqlite");
    std::fs::write(dir.path().join("watched.sqlite-wal"), vec![0u8; 4096]).unwrap();

    let clock_before = monotonic_clock_ms();
    let emitter = ProgressEmitter::with_interval(
        Some(progress_path.clone()),
        Some(fake_db),
        std::time::Duration::from_secs(60),
    );
    emitter.emit_transition("materialize", Some("date-type"), 10, 2, Some(&dsn));
    let clock_after = monotonic_clock_ms();
    let first: ProgressSnapshot =
        serde_json::from_slice(&std::fs::read(&progress_path).unwrap()).unwrap();
    assert_eq!(first.schema_version, 1);
    assert_eq!(first.pid, std::process::id());
    assert!(
        first.updated_at_monotonic_ms >= clock_before
            && first.updated_at_monotonic_ms <= clock_after.saturating_add(5_000),
        "updated_at_monotonic_ms={} must share OS CLOCK_MONOTONIC origin ({}..={})",
        first.updated_at_monotonic_ms,
        clock_before,
        clock_after
    );
    assert_eq!(first.phase, "materialize");
    assert_eq!(first.view.as_deref(), Some("date-type"));
    assert_eq!(first.items_done, 10);
    assert_eq!(first.pages_done, 2);
    assert_eq!(first.wal_bytes, Some(4096));
    assert!(first.rss_kib.is_some());
    assert!(!first.cursor.as_deref().unwrap_or("").contains(sentinel_pw));

    // Non-transition tick within 60s interval is throttled.
    emitter.emit_tick("materialize", Some("date-type"), 11, 2, Some("batch:1"));
    assert_eq!(emitter.emitted_count(), 1);

    // View transition forces immediate atomic rewrite; also verify set_wal_watch_db / peak_wal_bytes / rss_samples.
    let fake_db2 = dir.path().join("watched2.sqlite");
    std::fs::write(dir.path().join("watched2.sqlite-wal"), vec![0u8; 8192]).unwrap();
    emitter.set_wal_watch_db(Some(fake_db2));
    emitter.emit_transition("materialize", Some("native"), 25, 5, Some("page:5"));
    assert_eq!(emitter.emitted_count(), 2);
    assert_eq!(emitter.peak_wal_bytes(), Some(8192));
    assert!(emitter.rss_samples() >= 2);
    let second: ProgressSnapshot =
        serde_json::from_slice(&std::fs::read(&progress_path).unwrap()).unwrap();
    assert!(second.updated_at_monotonic_ms >= first.updated_at_monotonic_ms);
    assert_eq!(second.view.as_deref(), Some("native"));
    assert_eq!(second.items_done, 25);
    assert_eq!(second.pages_done, 5);
    assert_eq!(second.cursor.as_deref(), Some("page:5"));

    // 3. Background LivenessGuard refreshes `updated_at_monotonic_ms` without advancing business counters.
    let count_before_live = emitter.emitted_count();
    {
        let _guard = emitter.start_liveness_heartbeat(
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(20),
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while emitter.emitted_count() <= count_before_live {
            assert!(
                std::time::Instant::now() < deadline,
                "background liveness heartbeat did not publish within 2s"
            );
            std::thread::yield_now();
        }
    }
    let after_live: ProgressSnapshot =
        serde_json::from_slice(&std::fs::read(&progress_path).unwrap()).unwrap();
    assert!(after_live.updated_at_monotonic_ms >= second.updated_at_monotonic_ms);
    assert_eq!(after_live.phase, "materialize");
    assert_eq!(after_live.view.as_deref(), Some("native"));
    assert_eq!(after_live.items_done, 25);
    assert_eq!(after_live.pages_done, 5);

    // 4. Concurrent CAS-style ticks are serialized and never publish out-of-order lower counters.
    let conc_emitter = ProgressEmitter::with_interval(
        Some(progress_path.clone()),
        None,
        std::time::Duration::ZERO,
    );
    conc_emitter.emit_transition("cas_adopt", None, 0, 0, Some("start"));
    std::thread::scope(|scope| {
        for worker in 0..4u64 {
            let e = conc_emitter.clone();
            scope.spawn(move || {
                for step in 1..=20u64 {
                    let v = worker * 20 + step;
                    e.emit_tick("cas_adopt", None, v, 0, Some(&format!("batch:{v}")));
                }
            });
        }
    });
    let final_conc: ProgressSnapshot =
        serde_json::from_slice(&std::fs::read(&progress_path).unwrap()).unwrap();
    assert_eq!(final_conc.phase, "cas_adopt");
    assert_eq!(final_conc.items_done, 80);

    // Verify no temp files remain alongside progress.json.
    let leftovers: Vec<_> = std::fs::read_dir(progress_path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(leftovers, vec!["progress.json".to_owned()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preflight_reports_accurate_accounting_and_never_modifies_inputs() {
    let fx = SyntheticFixture::build().await;

    // Case 1: Brand-new (non-existent) target CAS root — preflight must NEVER create it.
    let nonexistent_target = fx._dir.path().join("cas-target-not-created");
    let bundle_before = file_fingerprint(&fx.bundle_path).unwrap();
    let source_before = dir_file_fingerprints(&fx.cas_source_dir);

    let report_fresh = preflight::run(PreflightArgs {
        bundle: fx.bundle_path.clone(),
        cas_source_roots: vec![fx.cas_source_dir.clone()],
        cas_target_root: nonexistent_target.clone(),
        json_report: None,
    })
    .await
    .unwrap();
    assert!(report_fresh.read_only);
    assert!(
        !nonexistent_target.exists(),
        "preflight must never create target CAS root"
    );
    assert_eq!(report_fresh.bundle_counts.works, 4);
    assert_eq!(report_fresh.bundle_counts.work_bodies, 1);
    assert_eq!(report_fresh.bundle_counts.files, 6);
    assert!(!report_fresh.cas.target_root_exists);
    assert_eq!(report_fresh.cas.unique_blobs_total, 6);
    assert_eq!(report_fresh.cas.source_objects_found, 6);
    assert_eq!(report_fresh.cas.source_objects_missing, 0);
    assert_eq!(report_fresh.cas.existing_manifests, 0);
    assert_eq!(report_fresh.cas.manifests_to_generate, 6);
    assert_eq!(report_fresh.cas.manifest_bytes_to_generate, 6 * (88 + 32));
    assert_eq!(
        report_fresh.cas.object_bytes_to_hash,
        report_fresh.cas.total_unique_blob_bytes
    );
    assert_eq!(report_fresh.ready_denominator.total_file_items, 6);
    assert_eq!(report_fresh.ready_denominator.resolvable_file_items, 6);
    assert_eq!(report_fresh.ready_denominator.missing_file_items, 0);
    assert_eq!(report_fresh.ready_denominator.already_ready_file_items, 0);
    assert_eq!(report_fresh.search_budget.estimated_documents, 4);
    assert!(report_fresh.search_budget.work_bodies_bytes > 2500);
    assert!(report_fresh.search_budget.estimated_search_index_bytes > 0);

    // Case 2: Partially populated target CAS (adopt 2 blobs, delete 1 source blob to verify missing accounting).
    {
        let target_store = weft_core::files::FileStore::open(&fx.cas_target_dir).unwrap();
        let cancel = weft_core::CancellationToken::new();
        for key in ["w1_orig", "w2_orig"] {
            let (hash, size) = &fx.blob_hashes[key];
            let src_file = fx.cas_source_dir.join(&hash[0..2]).join(hash);
            target_store
                .adopt_immutable_object(
                    &src_file,
                    &weft_core::files::Manifest {
                        hash: hash.clone(),
                        size: *size,
                    },
                    &cancel,
                )
                .unwrap();
        }
    }
    // Remove one un-adopted source object so we verify missing_source = 1.
    let (missing_hash, _) = &fx.blob_hashes["w4_orig"];
    std::fs::remove_file(
        fx.cas_source_dir
            .join(&missing_hash[0..2])
            .join(missing_hash),
    )
    .unwrap();

    let source_after_del = dir_file_fingerprints(&fx.cas_source_dir);
    let target_before = dir_file_fingerprints(&fx.cas_target_dir);
    let preflight_json = fx._dir.path().join("preflight-report.json");

    let report_partial = preflight::run(PreflightArgs {
        bundle: fx.bundle_path.clone(),
        cas_source_roots: vec![fx.cas_source_dir.clone()],
        cas_target_root: fx.cas_target_dir.clone(),
        json_report: Some(preflight_json.clone()),
    })
    .await
    .unwrap();
    assert!(preflight_json.is_file());
    assert!(report_partial.cas.target_root_exists);
    assert_eq!(report_partial.cas.existing_manifests, 2);
    assert_eq!(report_partial.cas.already_ready_in_target_cas, 2);
    assert_eq!(report_partial.cas.manifests_to_generate, 3);
    assert_eq!(report_partial.cas.source_objects_missing, 1);
    assert_eq!(report_partial.ready_denominator.total_file_items, 6);
    assert_eq!(report_partial.ready_denominator.resolvable_file_items, 5);
    assert_eq!(report_partial.ready_denominator.missing_file_items, 1);
    assert_eq!(report_partial.ready_denominator.already_ready_file_items, 2);

    // Assert zero writes to bundle, source CAS, or target CAS.
    assert_eq!(bundle_before, file_fingerprint(&fx.bundle_path).unwrap());
    assert_eq!(source_after_del, dir_file_fingerprints(&fx.cas_source_dir));
    assert_eq!(target_before, dir_file_fingerprints(&fx.cas_target_dir));
    let _ = source_before;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn db_stats_reports_readonly_disk_storage_generations_and_bodies() {
    let fx = SyntheticFixture::build().await;
    let progress_path = fx._dir.path().join("import-progress.json");
    let mut args = fx.import_args(true);
    args.progress_file = Some(progress_path.clone());
    importer::run(args).await.unwrap();
    assert!(progress_path.is_file());

    // Materialize a derived view generation directly in this test DB so `weft_mount_derived`
    // and `weft_mount_generation` are populated for db-stats inspection.
    #[cfg(target_os = "macos")]
    {
        let sqlite_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
        let owner = Owner::open_existing(&sqlite_url).await.unwrap();
        let library = Library::local(owner.clone(), "native-import-test");
        let store = weft_storage::Store::open_existing(&sqlite_url)
            .await
            .unwrap();
        let ns = std::sync::Arc::new(trove_host::mount::derived::Namespace::new(owner.clone()));
        let catalog = weft_mount_catalog::CatalogStore::initialize(&store)
            .await
            .unwrap()
            .with_derived_namespace(Some(ns.clone()));
        let root_receipt = library
            .apply(
                "db-stats-mount-root".into(),
                None,
                vec![trove_core::library::ItemMutation::Create {
                    temp_id: "root".into(),
                    kind: trove_core::library::ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: "Stats Mount Root".into(),
                    properties: trove_core::library::ItemProperties::new(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let (uid, gid) = bench::current_uid_gid(fx._dir.path()).unwrap();
        let mount_id = uuid::Uuid::now_v7().to_string();
        catalog
            .create_mount(&weft_mount_catalog::MountConfig {
                mount_id: mount_id.clone(),
                space: library.space(),
                root_item_id: root_receipt.created_items["root"].clone(),
                max_realized_entries: 100_000,
            })
            .await
            .unwrap();
        catalog
            .configure_attributes(&mount_id, uid, gid)
            .await
            .unwrap();
        let views = bench::load_all_five_views(&library).await.unwrap();
        let req = weft_mount_catalog::DerivedMount {
            boundary_id: uuid::Uuid::now_v7().to_string(),
            parent: weft_mount_catalog::OccurrenceId::ROOT,
            name: "date-type".into(),
            plan: trove_host::mount::derived::saved_plan(&views.date_type, &views.date_type.root)
                .unwrap(),
        };
        let _ = Box::pin(bench::compile_into_catalog(
            &catalog,
            &ns,
            &mount_id,
            &library.space(),
            &req,
            None,
        ))
        .await
        .unwrap();
        drop(catalog);
        drop(ns);
        store.close().await.unwrap();
        owner.close().await.unwrap();
    }

    // Keep a live WAL connection open with an uncheckpointed write so we verify db-stats
    // accurately reports non-zero WAL bytes and writes zero bytes to main DB or WAL.
    let wal_holder = rusqlite::Connection::open(&fx.sqlite_path).unwrap();
    wal_holder
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE IF NOT EXISTS _db_stats_wal_probe (k INTEGER PRIMARY KEY);
             INSERT INTO _db_stats_wal_probe VALUES (1);",
        )
        .unwrap();

    let main_before = file_fingerprint(&fx.sqlite_path).unwrap();
    let wal_path = fx.sqlite_path.with_file_name("target.sqlite-wal");
    let wal_before = file_fingerprint(&wal_path).expect("active WAL file present");
    assert!(wal_before.0 > 0);
    let stats_json = fx._dir.path().join("db-stats.json");

    let report = db_stats::run(DbStatsArgs {
        db: fx.sqlite_path.clone(),
        json: true,
        json_report: Some(stats_json.clone()),
    })
    .await
    .unwrap();

    // Source DB and active WAL must never be modified by db-stats.
    assert_eq!(main_before, file_fingerprint(&fx.sqlite_path).unwrap());
    assert_eq!(wal_before, file_fingerprint(&wal_path).unwrap());
    drop(wal_holder);
    assert!(stats_json.is_file());
    assert!(report.read_only);
    assert!(report.disk.main_db_bytes > 0);
    assert!(report.disk.wal_present && report.disk.wal_bytes > 0);
    assert!(report.pages.page_size > 0);
    assert!(report.pages.page_count > 0);
    assert_eq!(
        report.pages.freelist_bytes,
        report.pages.freelist_count * report.pages.page_size
    );
    assert!(!report.storage.objects.is_empty());
    assert_eq!(report.spaces.len(), 1);
    assert_eq!(report.spaces[0].workspace_id, "native-import-test");
    assert!(report.bodies.body_state_table_present);
    assert_eq!(report.bodies.body_state_rows, 1);
    assert_eq!(report.bodies.body_state_with_text, 1);
    assert_eq!(report.bodies.work_body_items_alive, 1);
    assert_eq!(report.bodies.file_items_alive, 6);
    assert_eq!(report.bodies.local_files_ready, 6);

    #[cfg(target_os = "macos")]
    {
        assert!(report.mount_derived_table_rows >= 1);
        let dt_view = report
            .mount_views
            .iter()
            .find(|v| v.view_name == "date-type")
            .expect("date-type view generation state reported");
        assert_eq!(dt_view.phase_counts.get("current").copied(), Some(1));
        assert!(dt_view.current_gen_seq.is_some());
    }

    let summary = db_stats::format_human_summary(&report);
    assert!(summary.contains("SQLite Read-Only Stats"));
    assert!(summary.contains("Bodies & Files"));
}

#[cfg(target_os = "macos")]
#[test]
fn scale_gate_fast_passes_under_15s_with_sql_explain_and_refresh_decisions() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::spawn(async {
            // Verify forbidden SQL EXPLAIN pattern detector catches aliased base-table scans and temp B-trees
            // while allowing explicit MATERIALIZE CTE scans and SCAN CONSTANT ROW.
            let bad_hits = scale_gate::detect_forbidden_plan_patterns(
                &[
                    "SCAN weft_item".into(),
                    "SCAN i".into(),
                    "SCAN ft USING COVERING INDEX idx_foo".into(),
                    "SCAN candidate".into(),
                    "USE TEMP B-TREE FOR ORDER BY".into(),
                ],
                false,
            );
            assert_eq!(
                bad_hits.len(),
                5,
                "expected all base-table/alias SCANs and TEMP B-TREE flagged: {bad_hits:?}"
            );
            let ok_hits = scale_gate::detect_forbidden_plan_patterns(
                &[
                    "MATERIALIZE matched".into(),
                    "SEARCH weft_mount_vfs_entry USING INDEX weft_mount_vfs_lookup (mount_id=? AND gen=? AND parent_inode=? AND name=?)".into(),
                    "SCAN matched".into(),
                    "SCAN CONSTANT ROW".into(),
                    "SCAN SUBQUERY 1".into(),
                ],
                false,
            );
            assert!(ok_hits.is_empty(), "false positive hits: {ok_hits:?}");

            let dir = tempfile::tempdir().unwrap();
            let report_path = dir.path().join("scale-gate-fast.json");
            let progress_path = dir.path().join("scale-gate-fast-progress.json");

            let report = scale_gate::run_fast(ScaleGateFastArgs {
                seed: 2026_1207,
                enforce_objects_local: false,
                json_report: Some(report_path.clone()),
                progress_file: Some(progress_path.clone()),
            })
            .await
            .unwrap();

            assert!(
                report.passed,
                "scale-gate fast failed: {:?}\nsql={:#?}\nrefresh={:#?}",
                report.failed_checks, report.sql_explain_checks, report.refresh_decision_checks
            );
            assert!(
                report.total_ms < 15_000.0,
                "scale-gate fast exceeded 15s budget: {:.1}ms (fixture={:.1}ms, gate={:.1}ms)",
                report.total_ms,
                report.fixture_build_ms,
                report.gate_exec_ms
            );
            assert!(report.fixture_build_ms > 0.0);
            assert!(report.gate_exec_ms > 0.0);
            assert_eq!(report.sql_explain_checks.len(), 10);
            assert!(report.sql_explain_checks.iter().all(|c| c.passed));
            assert!(!report.observed_objects_scope.is_empty());
            assert!(report_path.is_file());
            assert!(progress_path.is_file());
        })
        .await
        .unwrap();
    });
}

#[cfg(target_os = "macos")]
#[test]
fn scale_gate_full_covers_five_views_seven_metrics_and_verdict_rules() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::spawn(async {
            let fx = SyntheticFixture::build().await;
            importer::run(fx.import_args(true)).await.unwrap();

            // Record exact fingerprints of source DB + source CAS before `scale-gate full`.
            let src_db_before = file_fingerprint(&fx.sqlite_path).unwrap();
            let src_cas_before = dir_file_fingerprints(&fx.cas_target_dir);
            let verdict_offline_path = fx._dir.path().join("gate_verdict_offline.json");
            let progress_path = fx._dir.path().join("gate-full-progress.json");

            // 1. Offline run WITHOUT `--mount-point`: `mount_hot_lookup_p99_ms` MUST be reported
            //    as unmeasured (value=None, passed=false) while CatalogStore diagnostics are recorded
            //    separately, and `gate_verdict.json` MUST still be written!
            let offline = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: verdict_offline_path.clone(),
                cas_root: Some(fx.cas_target_dir.clone()),
                space_id: None, // auto-discovered strictly from baseline snapshot
                mount_point: None,
                flat_dir: None,
                nested_dirs: Vec::new(),
                live_batch_size: 2,
                ext_batch_size: 100,
                lookup_samples: 32,
                run_id: Some("test-run-offline".into()),
                waives: Vec::new(),
                progress_file: Some(progress_path.clone()),
            })
            .await
            .unwrap();

            assert!(verdict_offline_path.is_file());
            assert!(progress_path.is_file());
            assert!(offline.all_required_present);
            assert!(offline.catalog_hot_lookup_p99_ms.is_some());
            assert!(offline.catalog_hot_getattr_p99_ms.is_some());
            assert!(offline.peak_rss_mib.is_some());
            assert!(!offline.passed);
            assert_eq!(
                offline.failed_metrics,
                vec!["mount_hot_lookup_p99_ms"],
                "unexpected offline failures, metrics={:#?}",
                offline.metrics
            );
            let mount_metric = offline
                .metrics
                .iter()
                .find(|m| m.name == "mount_hot_lookup_p99_ms")
                .unwrap();
            assert!(mount_metric.value.is_none());
            assert!(!mount_metric.passed);
            assert!(mount_metric.measurement_point.contains("unmeasured"));

            // Nested metric MUST measure >= 2 real non-root nested workloads (never `<root>`).
            let nested_metric = offline
                .metrics
                .iter()
                .find(|m| m.name == "cold_nested_dir_first_page_ms")
                .unwrap();
            assert!(nested_metric.passed);
            assert!(nested_metric.samples >= 2);
            assert!(!nested_metric.measurement_point.contains("<root>"));

            // 2. Run WITH a real readable `--mount-point` directory + `--cas-root`: ALL 7 metrics pass.
            let mount_dir = fx._dir.path().join("mock-mount-tree");
            std::fs::create_dir_all(mount_dir.join("date-type/2026-12-03/video")).unwrap();
            std::fs::write(mount_dir.join("date-type/2026-12-03/video/a.mp4"), b"1").unwrap();
            std::fs::create_dir_all(mount_dir.join("native/Provider A")).unwrap();
            std::fs::write(mount_dir.join("native/Provider A/b.jpg"), b"2").unwrap();

            let verdict_path = fx._dir.path().join("gate_verdict.json");
            let verdict = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: verdict_path.clone(),
                cas_root: Some(fx.cas_target_dir.clone()),
                space_id: None,
                mount_point: Some(mount_dir.clone()),
                flat_dir: None,
                nested_dirs: Vec::new(),
                live_batch_size: 2,
                ext_batch_size: 100,
                lookup_samples: 32,
                run_id: Some("test-run-001".into()),
                waives: Vec::new(),
                progress_file: Some(progress_path.clone()),
            })
            .await
            .unwrap();

            // Source DB and source CAS must remain completely untouched.
            assert_eq!(
                src_db_before,
                file_fingerprint(&fx.sqlite_path).unwrap(),
                "scale-gate full must never write to source DB"
            );
            assert_eq!(
                src_cas_before,
                dir_file_fingerprints(&fx.cas_target_dir),
                "scale-gate full must never write to source CAS"
            );

            assert!(verdict_path.is_file());
            assert_eq!(verdict.run_id, "test-run-001");
            assert_eq!(verdict.baseline_workspace_id, "native-import-test");
            assert!(verdict.all_required_present);
            assert!(
                verdict.passed,
                "expected scale-gate full with --mount-point and --cas-root to pass, failed={:?}, metrics={:#?}",
                verdict.failed_metrics, verdict.metrics
            );
            for required_view in REQUIRED_FIVE_VIEWS {
                assert!(
                    verdict.views_covered.iter().any(|v| v == required_view),
                    "missing required view {required_view} in {:?}",
                    verdict.views_covered
                );
            }
            for required_metric in REQUIRED_SECTION_6_6_METRICS {
                let m = verdict
                    .metrics
                    .iter()
                    .find(|m| m.name == required_metric)
                    .unwrap_or_else(|| panic!("missing required §6.6 metric {required_metric}"));
                assert!(m.value.is_some());
                assert!(!m.unit.is_empty());
                assert!(!m.measurement_point.is_empty());
                assert_eq!(m.run_id, "test-run-001");
            }

            // 3. Omitting `--cas-root` MUST NOT pretend old_fd_ok = true; `rule_hot_swap_ms` fails
            //    with `old_fd=unmeasured` AND `gate_verdict.json` is still written!
            let verdict_nocas_path = fx._dir.path().join("gate_verdict_nocas.json");
            let nocas = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: verdict_nocas_path.clone(),
                cas_root: None,
                space_id: None,
                mount_point: Some(mount_dir),
                flat_dir: None,
                nested_dirs: Vec::new(),
                live_batch_size: 2,
                ext_batch_size: 100,
                lookup_samples: 16,
                run_id: Some("test-run-nocas".into()),
                waives: Vec::new(),
                progress_file: None,
            })
            .await
            .unwrap();
            assert!(verdict_nocas_path.is_file());
            assert!(!nocas.passed);
            assert!(nocas.failed_metrics.contains(&"rule_hot_swap_ms".to_owned()));
            let swap_m = nocas
                .metrics
                .iter()
                .find(|m| m.name == "rule_hot_swap_ms")
                .unwrap();
            assert!(!swap_m.passed);
            assert!(swap_m.measurement_point.contains("old_fd=unmeasured"));

            // Direct verdict evaluator checks: missing metric -> fail; threshold breach -> fail;
            // explicit waiver -> pass with waived_exception recorded.
            let base_ws = BaselineWorkspace {
                workspace_id: "ws".into(),
                epoch: "ep".into(),
                head: 10,
                change_head: 10,
            };
            let full_views: Vec<String> = REQUIRED_FIVE_VIEWS.iter().map(|s| (*s).into()).collect();
            let passing_metrics: Vec<GateMetricVerdict> = REQUIRED_SECTION_6_6_METRICS
                .iter()
                .map(|name| GateMetricVerdict {
                    name: (*name).into(),
                    value: Some(0.5),
                    threshold: 1.0,
                    comparator: "<".into(),
                    unit: "ms".into(),
                    samples: 10,
                    measurement_point: "unit-test".into(),
                    passed: true,
                    waived_exception: None,
                    run_id: "r1".into(),
                })
                .collect();

            // Missing one metric fails.
            let missing_one = scale_gate::evaluate_gate_verdict(
                "r1".into(),
                &base_ws,
                1.0,
                full_views.clone(),
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                Some(0.2),
                Some(0.2),
                passing_metrics[..6].to_vec(),
                &BTreeMap::new(),
                Some(100.0),
                1.0,
                0,
                10.0,
            );
            assert!(!missing_one.all_required_present);
            assert!(!missing_one.passed);

            // Failed threshold without waiver fails.
            let mut breached = passing_metrics.clone();
            breached[1].value = Some(450.0);
            breached[1].passed = false;
            let unwaived = scale_gate::evaluate_gate_verdict(
                "r2".into(),
                &base_ws,
                1.0,
                full_views.clone(),
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                Some(0.2),
                Some(0.2),
                breached.clone(),
                &BTreeMap::new(),
                Some(100.0),
                1.0,
                0,
                10.0,
            );
            assert!(unwaived.all_required_present);
            assert!(!unwaived.passed);
            assert!(unwaived.failed_metrics.contains(&breached[1].name));

            // Same failed threshold WITH explicit waiver passes and records waived_exception.
            let mut waives = BTreeMap::new();
            waives.insert(breached[1].name.clone(), "tracked in W3-spill".into());
            let waived = scale_gate::evaluate_gate_verdict(
                "r3".into(),
                &base_ws,
                1.0,
                full_views,
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                Some(0.2),
                Some(0.2),
                breached,
                &waives,
                None,
                1.0,
                0,
                10.0,
            );
            assert!(waived.passed);
            assert_eq!(
                waived.metrics[1].waived_exception.as_deref(),
                Some("tracked in W3-spill")
            );

            // Verify BaselineSnapshot::capture errors cleanly on missing file.
            let err = BaselineSnapshot::capture(
                &fx._dir.path().join("nope.sqlite"),
                None,
                None,
            )
            .await
            .err()
            .expect("expected missing DB error");
            assert!(err.to_string().contains("missing") || err.to_string().contains("inaccessible"));
        })
        .await
        .unwrap();
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_disables_peer_replication_enforces_0700_0600_redacts_dsn_and_validates_cas_hashes()
 {
    let fx = SyntheticFixture::build().await;
    importer::run(fx.import_args(true)).await.unwrap();

    // Seed an active peer pairing row with a secret bearer token in the source DB.
    let secret_token = "live-peer-token-must-be-scrubbed";
    {
        let conn = rusqlite::Connection::open(&fx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO weft_pairing (app_id, workspace_id, id, base_url, trusted_cert_pem, bearer_token, route, enabled) \
             VALUES ('trove', 'native-import-test', 'peer-1', 'https://peer.internal:8443', 'CERT', ?1, 'direct', 1)",
            [secret_token],
        )
        .unwrap();
    }

    // Capture baseline & derive two phase copies, and verify sample_file_hashes returns valid 64-hex hashes.
    let baseline = BaselineSnapshot::capture(&fx.sqlite_path, None, None)
        .await
        .unwrap();
    let sampled_hashes = baseline.sample_file_hashes(16).unwrap();
    assert_eq!(sampled_hashes.len(), 6);
    assert!(
        sampled_hashes
            .iter()
            .all(|h| snapshot::is_valid_cas_hash(h))
    );
    let derived = baseline.derive_copy("peer-check").unwrap();
    let explicit_dir = snapshot::create_private_tempdir("trove-explicit-").unwrap();
    let explicit_copy = explicit_dir.path().join("copy.sqlite");
    baseline.derive_copy_to(&explicit_copy).unwrap();

    // 1. Source DB MUST still have its untouched pairing row.
    let src_conn = snapshot::open_sqlite_readonly(&fx.sqlite_path).unwrap();
    let src_pairings: i64 = src_conn
        .query_row("SELECT COUNT(*) FROM weft_pairing", [], |r| r.get(0))
        .unwrap();
    assert_eq!(src_pairings, 1);

    // 2. Derived copies MUST have ZERO rows in `weft_pairing`.
    for copy_path in [&derived, &explicit_copy] {
        let copy_conn = snapshot::open_sqlite_readonly(copy_path).unwrap();
        let count: i64 = copy_conn
            .query_row("SELECT COUNT(*) FROM weft_pairing", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            count, 0,
            "weft_pairing must be cleared on disposable copies"
        );
    }

    // 3. Staging directory MUST be `0700` and derived DB file MUST be `0600` on Unix.
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let dir_mode = std::fs::metadata(derived.parent().unwrap()).unwrap().mode() & 0o777;
        let explicit_dir_mode = std::fs::metadata(explicit_dir.path()).unwrap().mode() & 0o777;
        let file_mode = std::fs::metadata(&derived).unwrap().mode() & 0o777;
        assert_eq!(
            dir_mode, 0o700,
            "staging dir must be 0700, got {:o}",
            dir_mode
        );
        assert_eq!(explicit_dir_mode, 0o700);
        assert_eq!(
            file_mode, 0o600,
            "derived DB file must be 0600, got {:o}",
            file_mode
        );
    }

    // 4. Credential-bearing DSN passed as `--db` MUST never leak secret/host/user into error diagnostics.
    let dsn_secret = "SuperSecretPgPass88";
    let dsn_err = snapshot::validate_readable_sqlite_source(Path::new(&format!(
        "postgres://trove_root:{dsn_secret}@10.20.30.40:5432/prod"
    )))
    .unwrap_err()
    .to_string();
    assert!(
        !dsn_err.contains(dsn_secret),
        "leaked DSN secret: {dsn_err}"
    );
    assert!(
        !dsn_err.contains("10.20.30.40"),
        "leaked DSN host: {dsn_err}"
    );
    assert!(
        !dsn_err.contains("trove_root"),
        "leaked DSN user: {dsn_err}"
    );

    // 5. Invalid/traversal CAS hashes MUST be rejected before joining shard paths.
    let cas_dst = explicit_dir.path().join("cas-dst");
    for bad_hash in [
        "../../etc/passwd",
        "ABCD".repeat(16).as_str(),
        "short1234",
        "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
    ] {
        assert!(!snapshot::is_valid_cas_hash(bad_hash));
        assert!(
            snapshot::copy_single_sharded(&fx.cas_target_dir, &cas_dst, "objects", bad_hash)
                .is_err(),
            "copy_single_sharded must reject invalid hash {bad_hash:?}"
        );
        assert!(
            snapshot::prepare_private_cas_copy(
                &fx.cas_target_dir,
                &cas_dst,
                &[bad_hash.to_owned()],
            )
            .is_err(),
            "prepare_private_cas_copy must reject invalid hash {bad_hash:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_wal_zero_sidecar_creation_and_concurrent_writer_pinned_snapshot() {
    // Part A: Idle WAL-mode DB with NO `-wal` and NO `-shm` in source dir:
    // snapshot_sqlite_readonly AND db_stats MUST NOT create `-wal` or `-shm` in the source directory!
    let fx = SyntheticFixture::build().await;
    importer::run(fx.import_args(true)).await.unwrap();
    {
        let conn = rusqlite::Connection::open(&fx.sqlite_path).unwrap();
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }
    let src_dir = fx.sqlite_path.parent().unwrap();
    let wal_path = fx.sqlite_path.with_file_name("target.sqlite-wal");
    let shm_path = fx.sqlite_path.with_file_name("target.sqlite-shm");
    assert!(
        !wal_path.exists() && !shm_path.exists(),
        "setup: idle DB must have no sidecars"
    );

    let snap_out = src_dir.join("idle-snap.sqlite");
    let snap_meta = snapshot::snapshot_sqlite_readonly(&fx.sqlite_path, &snap_out, None).unwrap();
    assert!(snap_meta.staged_idle_copy);
    assert!(
        !wal_path.exists(),
        "snapshot created -wal on idle source DB"
    );
    assert!(
        !shm_path.exists(),
        "snapshot created -shm on idle source DB"
    );

    let _stats = db_stats::run(DbStatsArgs {
        db: fx.sqlite_path.clone(),
        json: true,
        json_report: None,
    })
    .await
    .unwrap();
    assert!(
        !wal_path.exists(),
        "db-stats created -wal on idle source DB"
    );
    assert!(
        !shm_path.exists(),
        "db-stats created -shm on idle source DB"
    );

    // Part B: Idle WAL DB with an uncheckpointed `-wal` file and NO `-shm` (e.g. cold backup copy):
    // staging must replay committed WAL rows inside private 0700 tempdir without creating `-shm` in source dir.
    let wal_only_dir = tempfile::tempdir().unwrap();
    let orig_db = wal_only_dir.path().join("orig.sqlite");
    let orig_wal = wal_only_dir.path().join("orig.sqlite-wal");
    let copied_dir = tempfile::tempdir().unwrap();
    let copied_db = copied_dir.path().join("unclean.sqlite");
    let copied_wal = copied_dir.path().join("unclean.sqlite-wal");
    let copied_shm = copied_dir.path().join("unclean.sqlite-shm");
    {
        let w = rusqlite::Connection::open(&orig_db).unwrap();
        w.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT NOT NULL);
             INSERT INTO t VALUES ('a', 'main');
             PRAGMA wal_checkpoint(TRUNCATE);
             INSERT INTO t VALUES ('b', 'uncheckpointed_wal_value');",
        )
        .unwrap();
        std::fs::copy(&orig_db, &copied_db).unwrap();
        std::fs::copy(&orig_wal, &copied_wal).unwrap();
    }
    assert!(!copied_shm.exists());
    let unclean_snap = wal_only_dir.path().join("unclean-snap.sqlite");
    let meta_unclean = snapshot::snapshot_sqlite_readonly(&copied_db, &unclean_snap, None).unwrap();
    assert!(meta_unclean.staged_idle_copy);
    assert!(
        !copied_shm.exists(),
        "snapshot must never create -shm in source dir"
    );
    let check_conn = snapshot::open_sqlite_readonly(&unclean_snap).unwrap();
    let val: String = check_conn
        .query_row("SELECT v FROM t WHERE k = 'b'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(val, "uncheckpointed_wal_value");

    // Part C: Active `-shm` DB with continuous concurrent writer committing rows during snapshot:
    // pinned read transaction must complete cleanly without infinite Backup::step restarts.
    let busy_dir = tempfile::tempdir().unwrap();
    let busy_db = busy_dir.path().join("busy.sqlite");
    {
        let init = rusqlite::Connection::open(&busy_db).unwrap();
        init.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);
             INSERT INTO log (payload) VALUES ('seed-0');",
        )
        .unwrap();
    }
    let stop_writer = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let started_writer = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_clone = stop_writer.clone();
    let started_clone = started_writer.clone();
    let busy_db_for_writer = busy_db.clone();
    let writer_handle = std::thread::spawn(move || {
        let w = rusqlite::Connection::open(&busy_db_for_writer).unwrap();
        w.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
        w.execute(
            "INSERT INTO log (payload) VALUES ('active-writer-ready')",
            [],
        )
        .unwrap();
        started_clone.store(true, std::sync::atomic::Ordering::Release);
        let mut seq = 1u64;
        while !stop_clone.load(std::sync::atomic::Ordering::Acquire) {
            let _ = w.execute(
                "INSERT INTO log (payload) VALUES (?1)",
                [format!("payload-{seq}-{}", "x".repeat(256))],
            );
            seq += 1;
        }
    });
    while !started_writer.load(std::sync::atomic::Ordering::Acquire) {
        std::thread::yield_now();
    }
    let busy_snap = busy_dir.path().join("busy-snap.sqlite");
    let busy_meta = snapshot::snapshot_sqlite_readonly(&busy_db, &busy_snap, None).unwrap();
    stop_writer.store(true, std::sync::atomic::Ordering::Release);
    writer_handle.join().unwrap();
    assert!(!busy_meta.staged_idle_copy);
    assert!(busy_meta.pages_copied > 0);
    let busy_check = snapshot::open_sqlite_readonly(&busy_snap).unwrap();
    let busy_rows: i64 = busy_check
        .query_row("SELECT COUNT(*) FROM log", [], |r| r.get(0))
        .unwrap();
    assert!(busy_rows >= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_colliding_output_paths_before_writing() {
    let fx = SyntheticFixture::build().await;
    importer::run(fx.import_args(true)).await.unwrap();
    let db_before = file_fingerprint(&fx.sqlite_path).unwrap();
    let bundle_before = file_fingerprint(&fx.bundle_path).unwrap();

    // 1. Direct guard checks: same file, -wal/-shm sidecar, inside protected dir, duplicate outputs.
    let wal_collision = fx.sqlite_path.with_file_name("target.sqlite-wal");
    let shm_collision = fx.sqlite_path.with_file_name("target.sqlite-shm");
    assert!(
        validate_output_paths_disjoint(
            &[("--progress-file", fx.sqlite_path.as_path())],
            &[("--db", fx.sqlite_path.as_path())],
            &[],
        )
        .is_err()
    );
    assert!(
        validate_output_paths_disjoint(
            &[("--json-report", wal_collision.as_path())],
            &[("--db", fx.sqlite_path.as_path())],
            &[],
        )
        .is_err()
    );
    assert!(
        validate_output_paths_disjoint(
            &[("--output", shm_collision.as_path())],
            &[("--db", fx.sqlite_path.as_path())],
            &[],
        )
        .is_err()
    );
    assert!(
        validate_output_paths_disjoint(
            &[(
                "--json-report",
                fx.cas_target_dir.join("report.json").as_path()
            )],
            &[],
            &[("--cas-root", fx.cas_target_dir.as_path())],
        )
        .is_err()
    );
    let dup = fx._dir.path().join("same.json");
    assert!(
        validate_output_paths_disjoint(
            &[
                ("--output", dup.as_path()),
                ("--progress-file", dup.as_path())
            ],
            &[],
            &[],
        )
        .is_err()
    );

    // 2. End-to-end subcommands reject collisions BEFORE modifying source DB or bundle.
    assert!(
        db_stats::run(DbStatsArgs {
            db: fx.sqlite_path.clone(),
            json: true,
            json_report: Some(fx.sqlite_path.clone()),
        })
        .await
        .is_err()
    );
    assert!(
        preflight::run(PreflightArgs {
            bundle: fx.bundle_path.clone(),
            cas_source_roots: vec![fx.cas_source_dir.clone()],
            cas_target_root: fx.cas_target_dir.clone(),
            json_report: Some(fx.bundle_path.clone()),
        })
        .await
        .is_err()
    );
    let mut bad_import = fx.import_args(false);
    bad_import.progress_file = Some(fx.sqlite_path.with_file_name("target.sqlite-wal"));
    assert!(importer::run(bad_import).await.is_err());

    assert_eq!(db_before, file_fingerprint(&fx.sqlite_path).unwrap());
    assert_eq!(bundle_before, file_fingerprint(&fx.bundle_path).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn db_stats_fails_closed_on_missing_current_schema_tables() {
    let dir = tempfile::tempdir().unwrap();
    let legacy_db = dir.path().join("legacy.sqlite");
    {
        let conn = rusqlite::Connection::open(&legacy_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE weft_item (local_id INTEGER PRIMARY KEY, alive INTEGER, kind TEXT, types TEXT);",
        )
        .unwrap();
    }
    let err = db_stats::run(DbStatsArgs {
        db: legacy_db,
        json: true,
        json_report: None,
    })
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("missing required table"),
        "db-stats must fail closed on missing current-schema tables, got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preflight_fails_closed_on_non_bundle_corrupt_manifest_and_orphan_target_object() {
    let dir = tempfile::tempdir().unwrap();
    let src_cas = dir.path().join("src-cas");
    let dst_cas = dir.path().join("dst-cas");
    std::fs::create_dir_all(&src_cas).unwrap();
    std::fs::create_dir_all(&dst_cas).unwrap();

    // 1. Non-bundle SQLite DB MUST fail closed instead of reporting 0 files / 0 missing.
    let non_bundle = dir.path().join("not-a-bundle.sqlite");
    {
        let conn = rusqlite::Connection::open(&non_bundle).unwrap();
        conn.execute_batch("CREATE TABLE random_data (id INTEGER PRIMARY KEY);")
            .unwrap();
    }
    let err = preflight::run(PreflightArgs {
        bundle: non_bundle,
        cas_source_roots: vec![src_cas.clone()],
        cas_target_root: dst_cas.clone(),
        json_report: None,
    })
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("missing required table"),
        "expected non-bundle schema error, got: {err}"
    );

    // 2. Bundle with invalid/traversal blake3_hex MUST be rejected.
    let bad_hash_bundle = dir.path().join("bad-hash.sqlite");
    {
        let db = Database::connect(importer::sqlite_rwc_url(&bad_hash_bundle).unwrap())
            .await
            .unwrap();
        create_bundle_schema(&db).await.unwrap();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) \
             VALUES (1, 1, 'original', 1, 'primary', 10, '../../etc/passwd')",
        ))
        .await
        .unwrap();
        db.close().await.unwrap();
    }
    assert!(
        preflight::run(PreflightArgs {
            bundle: bad_hash_bundle,
            cas_source_roots: vec![src_cas.clone()],
            cas_target_root: dst_cas.clone(),
            json_report: None,
        })
        .await
        .is_err()
    );

    // 3. Corrupted manifest + orphan target object (missing from source) MUST NOT be counted Ready/resolvable.
    let fx = SyntheticFixture::build().await;
    // Adopt w1_orig validly into target CAS, then corrupt its embedded hash in the manifest header.
    let (h1, s1) = fx.blob_hashes["w1_orig"].clone();
    let (h2, s2) = fx.blob_hashes["w2_orig"].clone();
    {
        let target_store = weft_core::files::FileStore::open(&fx.cas_target_dir).unwrap();
        let cancel = weft_core::CancellationToken::new();
        let src_file = fx.cas_source_dir.join(&h1[0..2]).join(&h1);
        target_store
            .adopt_immutable_object(
                &src_file,
                &weft_core::files::Manifest {
                    hash: h1.clone(),
                    size: s1,
                },
                &cancel,
            )
            .unwrap();
    }
    // Corrupt byte 8 of w1_orig's manifest (the embedded 64-hex hash field), keeping exact byte length & magic!
    let m1_path = fx
        .cas_target_dir
        .join("manifests")
        .join(&h1[0..2])
        .join(&h1[2..4])
        .join(&h1);
    let mut m1_bytes = std::fs::read(&m1_path).unwrap();
    m1_bytes[8] = if m1_bytes[8] == b'0' { b'1' } else { b'0' };
    std::fs::write(&m1_path, &m1_bytes).unwrap();

    // Place w2_orig ONLY in target CAS `objects/` (NO manifest!) and delete it from source CAS:
    // matches `importer.rs` where an orphan target object without manifest cannot be adopted when source lacks it.
    let orphan_dst = fx
        .cas_target_dir
        .join("objects")
        .join(&h2[0..2])
        .join(&h2[2..4])
        .join(&h2);
    std::fs::create_dir_all(orphan_dst.parent().unwrap()).unwrap();
    let src2 = fx.cas_source_dir.join(&h2[0..2]).join(&h2);
    std::fs::copy(&src2, &orphan_dst).unwrap();
    std::fs::remove_file(&src2).unwrap();
    assert_eq!(std::fs::metadata(&orphan_dst).unwrap().len(), s2);

    let report = preflight::run(PreflightArgs {
        bundle: fx.bundle_path.clone(),
        cas_source_roots: vec![fx.cas_source_dir.clone()],
        cas_target_root: fx.cas_target_dir.clone(),
        json_report: None,
    })
    .await
    .unwrap();

    assert_eq!(
        report.cas.existing_manifests, 0,
        "corrupted manifest must not count as valid"
    );
    assert_eq!(report.cas.invalid_target_manifests, 1);
    assert_eq!(report.ready_denominator.already_ready_file_items, 0);
    assert_eq!(report.cas.target_orphan_objects_without_manifest, 1);
    assert_eq!(report.cas.source_objects_missing, 1);
    assert_eq!(report.ready_denominator.missing_file_items, 1);
    assert_eq!(report.ready_denominator.resolvable_file_items, 5);
}
