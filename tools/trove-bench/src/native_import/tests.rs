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
        DirectoryKey, ViewEntry, ViewLookupRequest, ViewPageRequest, ViewRecord, ViewTarget,
        presets,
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
        "CREATE TABLE work_bodies (work_id INTEGER PRIMARY KEY, body_text TEXT NOT NULL, content_kind TEXT NOT NULL DEFAULT 'plain')",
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
            "INSERT INTO authors (id, source_provider, external_ns, external_val, title, aliases_json, source_url, ext_json) VALUES (1, 'provider-a', 'trove.provider-a', 'creator:creator-alpha', 'creator-alpha', ?, 'https://example.invalid/u/creator-alpha', ?)",
            vec![
                serde_json::json!(["Alpha Studio"]).to_string().into(),
                serde_json::json!({"tier": "verified"}).to_string().into(),
            ],
        )
        .await
        .unwrap();
        exec(
            "INSERT INTO collections (id, source_provider, external_ns, external_val, title, source_url, ext_json) VALUES (1, 'provider-a', 'trove.provider-a', 'col:series-one', 'Series One', 'https://example.invalid/c/series-one', NULL)",
            Vec::new(),
        )
        .await
        .unwrap();
        exec(
            "INSERT INTO tags (id, source_provider, external_ns, external_val, title, translated_name, ext_json) VALUES (1, 'provider-a', 'trove.provider-a', 'landscape', 'landscape', 'Scenic View', NULL)",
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
             (1, 'provider-a', 'creator-alpha', 'trove.provider-a', 'post:w-001', ?, 'Compact intro with horizon_summary_token for catalog search', 1786773900000, NULL, 'minute', 'https://example.invalid/w/001', 'example.invalid', ?), \
             (2, 'provider-a', 'creator-alpha', 'trove.provider-a', 'post:w-002', 'Local Clock Sketch', NULL, NULL, '2026-09-20 07:45', 'local', NULL, NULL, NULL), \
             (3, 'provider-b', NULL, 'trove.provider-b', 'post:w-003', 'Summer Coast Photo', NULL, 1790812800000, NULL, 'second', NULL, NULL, NULL), \
             (4, 'local', NULL, 'trove.local', 'local-work:w-004', 'Local Archive Reel', NULL, 1793592000000, NULL, 'second', NULL, NULL, NULL)",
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
            "INSERT INTO work_bodies (work_id, body_text, content_kind) VALUES (1, ?, 'plain')",
            vec![long_body.into()],
        )
        .await
        .unwrap();

        // Artifacts across two import days (UTC+8):
        // 2026-12-03T04:00:00Z = 1_796_270_400_000 ms => UTC+8 2026-12-03 12:00
        // 2026-12-01T04:00:00Z = 1_796_097_600_000 ms => UTC+8 2026-12-01 12:00
        exec(
            "INSERT INTO artifacts (id, work_id, source_provider, import_day, external_ns, external_val, title, original_name, media_kind, media_mime, media_role, page_ordinal, width, height, duration_ms, first_import_ms, latest_import_ms, source_url, source_host, rating100, collection_name, ext_json) VALUES \
             (1, 1, 'provider-a', '2026-12-03', 'trove.provider-a', 'media:a-001', 'symphony.mp4', 'symphony.mp4', 'video', 'video/mp4', 'primary', 1, 1920, 1080, 62000, 1796270400000, 1796270400000, NULL, NULL, 90, NULL, NULL), \
             (2, 2, 'provider-a', '2026-12-01', 'trove.provider-a', 'media:a-002', 'sketch.jpg', 'sketch.jpg', 'image', 'image/jpeg', 'primary', 1, 1200, 900, NULL, 1796097600000, 1796097600000, NULL, NULL, NULL, NULL, NULL), \
             (3, 3, 'provider-b', '2026-12-03', 'trove.provider-b', 'media:a-003', 'beach.jpg', 'beach.jpg', 'image', 'image/jpeg', 'primary', 1, 1600, 1200, NULL, 1796270400000, 1796270400000, NULL, NULL, NULL, NULL, NULL), \
             (4, 4, 'local', '2026-12-01', 'trove.local', 'local-member:01950000-0000-7000-8000-000000000004', 'local-clip.mp4', 'local-clip.mp4', 'video', 'video/mp4', 'primary', 1, 1280, 720, 15000, 1796097600000, 1796097600000, NULL, NULL, 75, NULL, NULL)",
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
             (1, 3, 'provider-b', 'root-b', 'albums/summer', 'albums/summer/beach.jpg', 'trove.provider-b', 'loc-003'), \
             (2, 4, 'local', 'root-local', 'archive/2026', 'archive/2026/local-clip.mp4', 'trove.local', 'loc-004')",
            Vec::new(),
        )
        .await
        .unwrap();

        // Edges exercising all documented relation types, typed classification, and unclassifiable reporting.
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
             (1, 'provider-a', 'acct-default', 'w-001/a-001', 'v1', ?, ?, 'trove.provider-a', 'media:a-001')",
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
            cas_jobs: Some(1),
            batch_size: 4,
            checkpoint_every: 2,
            save_views,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some("native-import-test".into()),
            profile_name: Some("synthetic-vnext".into()),
            state_db: Some(self.state_db_path.clone()),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: false,
            json_report: None,
            progress_file: None,
        }
    }
}

async fn view_record_map(library: &Library) -> BTreeMap<String, ViewRecord> {
    let views = library.view_store();
    let page = views.list(String::new(), 128).await.unwrap();
    page.entries
        .into_iter()
        .filter_map(|v| {
            let id = v.spec.mount.as_ref()?.definition.identity.id.clone();
            Some((id, v))
        })
        .collect()
}

async fn list_view_dir(
    library: &Library,
    view_item_id: &str,
    dir: &DirectoryKey,
) -> Vec<ViewEntry> {
    let views = library.view_store();
    let plan = views.open_mount(view_item_id.to_owned()).await.unwrap();
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = views
            .page_mount(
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

async fn descend_view(library: &Library, view_item_id: &str, path: &[&str]) -> DirectoryKey {
    let views = library.view_store();
    let plan = views.open_mount(view_item_id.to_owned()).await.unwrap();
    let mut dir = plan.root.clone();
    for component in path {
        let found = views
            .lookup_mount(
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
    assert_eq!(report.counts.edges, 7);
    assert_eq!(report.counts.related_edges_classified, 3);
    assert_eq!(report.counts.related_edges_unclassified, 1);
    assert_eq!(report.unclassified_relations.len(), 1);
    assert_eq!(report.unclassified_relations[0].edge_row_id, 5);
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
            .filter(|v| v.kind == "view")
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
    let views = view_record_map(&library).await;

    // 1. Verify `date-type`: mtime_ns ordering, UTC+8 [yy-mm-dd HH.MM], LocalDateTime literal, 245B full-title, preferred variant.
    let dt_id = &views[presets::DATE_TYPE_VIEW].item_id;
    let dt_plan = library
        .view_store()
        .open_mount(dt_id.clone())
        .await
        .unwrap();
    let dt_days = list_view_dir(&library, dt_id, &dt_plan.root).await;
    let day_mtimes: BTreeMap<String, i64> = dt_days
        .iter()
        .map(|e| (e.name.clone(), e.mtime_ns.expect("date dir mtime_ns")))
        .collect();
    assert!(day_mtimes.contains_key("2026-12-03"));
    assert!(day_mtimes.contains_key("2026-12-01"));
    assert!(day_mtimes["2026-12-03"] > day_mtimes["2026-12-01"]);

    let dec03 = descend_view(&library, dt_id, &["2026-12-03"]).await;
    let dec03_entries = list_view_dir(&library, dt_id, &dec03).await;
    assert_eq!(dec03_entries.len(), 2);
    assert_eq!(dec03_entries[0].name, "other");
    assert!(matches!(
        dec03_entries[0].target,
        ViewTarget::Directory { .. }
    ));
    let w1_entry = &dec03_entries[1];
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
    let dec01_other = descend_view(&library, dt_id, &["2026-12-01", "other"]).await;
    let dec01_others = list_view_dir(&library, dt_id, &dec01_other).await;
    assert_eq!(dec01_others.len(), 1);
    assert!(
        dec01_others[0]
            .name
            .starts_with("pa.creator-alpha [26-09-20 07.45] "),
        "expected literal LocalDateTime without TZ shift, got: {}",
        dec01_others[0].name
    );

    // Local SourceTree file renders `lc.archive` source label in date-type.
    let dec01 = descend_view(&library, dt_id, &["2026-12-01"]).await;
    let dec01_entries = list_view_dir(&library, dt_id, &dec01).await;
    assert_eq!(dec01_entries.len(), 2);
    assert_eq!(dec01_entries[0].name, "other");
    assert!(matches!(
        dec01_entries[0].target,
        ViewTarget::Directory { .. }
    ));
    assert!(matches!(dec01_entries[1].target, ViewTarget::File { .. }));
    assert!(
        dec01_entries[1].name.starts_with("lc.archive "),
        "expected lc.<top_dir> source label, got: {}",
        dec01_entries[1].name
    );

    // 2. Verify `native`: Provider A (CreatorWorks), Provider B (SourceTree), local (SourceTree).
    let nv_id = &views[presets::NATIVE_VIEW].item_id;
    let nv_plan = library
        .view_store()
        .open_mount(nv_id.clone())
        .await
        .unwrap();
    let nv_roots: BTreeSet<String> = list_view_dir(&library, nv_id, &nv_plan.root)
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

    let pa_creator = descend_view(&library, nv_id, &["Provider A", "creator-alpha"]).await;
    let pa_works = list_view_dir(&library, nv_id, &pa_creator).await;
    assert_eq!(pa_works.len(), 2);

    let pb_summer = descend_view(&library, nv_id, &["Provider B", "albums", "summer"]).await;
    let pb_files = list_view_dir(&library, nv_id, &pb_summer).await;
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

    let local_2026 = descend_view(&library, nv_id, &["local", "archive", "2026"]).await;
    let local_files = list_view_dir(&library, nv_id, &local_2026).await;
    assert_eq!(local_files.len(), 1);
    assert_eq!(local_files[0].name, "local-clip.mp4");

    // 3. Verify `imported-file` LocationTree.
    let imp_id = &views[IMPORTED_FILE_VIEW_ID].item_id;
    let imp_summer = descend_view(&library, imp_id, &["albums", "summer"]).await;
    let imp_summer_files = list_view_dir(&library, imp_id, &imp_summer).await;
    assert_eq!(imp_summer_files.len(), 1);
    assert_eq!(imp_summer_files[0].name, "beach.jpg");

    let imp_archive = descend_view(&library, imp_id, &["archive", "2026"]).await;
    let imp_archive_files = list_view_dir(&library, imp_id, &imp_archive).await;
    assert_eq!(imp_archive_files.len(), 1);
    assert_eq!(imp_archive_files[0].name, "local-clip.mp4");

    // 4. Verify `_objects` contains ALL 6 distinct `trove:file` objects (including both variants).
    let obj_id = &views[OBJECTS_VIEW_ID].item_id;
    let obj_plan = library
        .view_store()
        .open_mount(obj_id.clone())
        .await
        .unwrap();
    let obj_entries = list_view_dir(&library, obj_id, &obj_plan.root).await;
    assert_eq!(obj_entries.len(), 6);
    let obj_hashes: BTreeSet<String> = obj_entries.iter().map(|e| e.name.clone()).collect();
    for (hash, _) in fx.blob_hashes.values() {
        assert!(obj_hashes.contains(hash), "missing {hash} in _objects");
    }

    // 5. Verify `rated` includes only rated works (Work 1 & Work 4).
    let rated_id = &views[RATED_VIEW_ID].item_id;
    let rated_plan = library
        .view_store()
        .open_mount(rated_id.clone())
        .await
        .unwrap();
    let rated_entries = list_view_dir(&library, rated_id, &rated_plan.root).await;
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
fn flat_target_prefers_the_widest_eligible_directory_across_views() {
    let date = vec!["2026-12-01".to_owned(), "other".to_owned()];
    let native = vec!["local".to_owned(), "archive".to_owned()];
    assert_eq!(
        bench::select_flat_target(None, Some((date.clone(), 2)), Some((native.clone(), 9))),
        Some(("native".into(), native, true, Some(9)))
    );
    assert_eq!(
        bench::select_flat_target(None, Some((date.clone(), 2)), None),
        Some(("date-type".into(), date, true, Some(2)))
    );
    assert!(bench::select_flat_target(None, None, None).is_none());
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
    let library = Library::local(owner.clone(), "native-import-test");
    let date_plan = bench::load_all_five_views(&library)
        .await
        .unwrap()
        .date_type;
    let head_before = library.state().await.unwrap().change_head;
    owner.close().await.unwrap();

    // A day mixes videos and other/. Only its files-only child qualifies for flat timing.
    let day = ["2026-12-01".to_owned()];
    let mixed = bench::cold_first_page_directory(
        &sqlite_url,
        "native-import-test",
        "flat",
        "date-type",
        &date_plan,
        &day,
        false,
        None,
    )
    .await
    .expect_err("a mixed day cannot be timed as a flat directory");
    assert!(mixed.to_string().contains("--wide-flat-dir"));
    let other = bench::cold_first_page_directory(
        &sqlite_url,
        "native-import-test",
        "flat",
        "date-type",
        &date_plan,
        &[day[0].clone(), "other".to_owned()],
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(other.directory_entry_count, Some(1));

    // 1. Read-only benchmark mode (must NOT mutate target SQLite).
    let ro = bench::run(BenchArgs {
        target_sqlite: fx.sqlite_path.clone(),
        cas_root: Some(fx.cas_target_dir.clone()),
        space_id: Some("native-import-test".into()),
        mount_path: None,
        wide_flat_dir: None,
        nested_dirs: Vec::new(),
        search_query: Some("deep_narrative_tail_token".into()),
        mutate_live: false,
        live_batch_size: 8,
        ext_batch_size: 100,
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
    assert!(ro.catalog_store_p99_ms.is_some());
    assert!(ro.fskit_p99_ms.is_none());
    assert!(ro.fskit_hot.is_none());
    let flat = ro.cold_flat_dir.as_ref().expect("cold_flat_dir present");
    assert!(!flat.full_path.is_empty());
    assert!(flat.auto_detected_target);
    assert!(flat.view != "date-type" || flat.path.len() > 1);
    assert!(
        ro.cold_nested_dirs
            .iter()
            .all(|d| d.view != "date-type" || d.path.len() > 1)
    );
    assert!(flat.directory_entry_count.is_some_and(|n| n > 0));
    assert!(flat.first_page_entries > 0 && flat.first_page_entries <= 128);
    assert!(ro.cold_nested_dir.is_some());
    assert!(ro.cold_nested_dirs.len() >= 2);
    assert!(ro.search.total_hits >= 1);
    assert!(ro.live_mutations.is_none());
    assert!(ro.peak_rss_bytes.is_some());
    assert!(ro.rss_under_1536_mib);
    assert!(ro.wal_under_512_mib);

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

    // 2. Live-mutation benchmark mode: first verify passing an ordinary local directory as
    //    `--mount-path` fails closed (never reporting APFS timings as live FSKit latency).
    let ordinary_dir = fx._dir.path().join("bench-ordinary-local-dir");
    std::fs::create_dir_all(ordinary_dir.join("date-type/2026-12-03/other")).unwrap();
    std::fs::write(ordinary_dir.join("date-type/2026-12-03/a.mp4"), b"1").unwrap();
    let bad_mount_err = bench::run(BenchArgs {
        target_sqlite: fx.sqlite_path.clone(),
        cas_root: Some(fx.cas_target_dir.clone()),
        space_id: Some("native-import-test".into()),
        mount_path: Some(ordinary_dir),
        wide_flat_dir: None,
        nested_dirs: Vec::new(),
        search_query: Some("Panorama".into()),
        mutate_live: false,
        live_batch_size: 8,
        ext_batch_size: 100,
        lookup_samples: 16,
        json_report: None,
        progress_file: None,
    })
    .await
    .expect_err("ordinary local directory must be rejected as --mount-path");
    assert!(
        bad_mount_err.to_string().contains("weftfs"),
        "expected weftfs mount validation error, got: {bad_mount_err}"
    );

    //    Now run full live-mutation benchmark mode (Partial refresh on BOTH date-type & native +
    //    all 5 scopes, single-plugin + global rule hot-switch via complete_derived_rule_switch
    //    with zero CRDT writes, open old fd continuous read + candidate failure keeping active
    //    generation, and genuine 100-item pure metadata slow batch hitting Unchanged across all 5 views).
    let report_path = fx._dir.path().join("bench-live-report.json");
    let live = bench::run(BenchArgs {
        target_sqlite: fx.sqlite_path.clone(),
        cas_root: Some(fx.cas_target_dir.clone()),
        space_id: Some("native-import-test".into()),
        mount_path: None,
        wide_flat_dir: None,
        nested_dirs: Vec::new(),
        search_query: Some("Panorama".into()),
        mutate_live: true,
        live_batch_size: 8,
        ext_batch_size: 100,
        lookup_samples: 32,
        json_report: Some(report_path.clone()),
        progress_file: None,
    })
    .await
    .unwrap();
    assert!(report_path.is_file());
    assert!(live.fskit_p99_ms.is_none());
    assert!(live.fskit_hot.is_none());
    let lm = live.live_mutations.expect("live_mutations present");
    assert_eq!(lm.live_refresh.batch_items, 8);
    assert!(lm.live_refresh.date_type_is_partial);
    assert_eq!(lm.live_refresh.date_type_dirty_subtrees, 0);
    assert!(lm.live_refresh.native_is_partial);
    assert_eq!(lm.live_refresh.observed_scopes.len(), 5);
    assert!(lm.live_refresh.new_entry_visible_in_date_type);
    assert!(lm.live_refresh.new_entry_visible_in_native);
    assert!(lm.rule_hot_swap.zero_crdt_writes);
    assert_eq!(
        lm.rule_hot_swap.change_head_before,
        lm.rule_hot_swap.change_head_after
    );
    assert!(lm.rule_hot_swap.single_plugin_digest_changed);
    assert!(lm.rule_hot_swap.single_plugin_cow_reused);
    assert!(lm.rule_hot_swap.single_plugin_new_label_visible);
    assert!(lm.rule_hot_swap.single_plugin_old_label_absent);
    assert!(lm.rule_hot_swap.candidate_failure_preserves_active_ok);
    assert!(lm.rule_hot_swap.digest_changed);
    assert!(lm.rule_hot_swap.new_name_visible);
    assert!(lm.rule_hot_swap.old_name_absent);
    assert!(lm.rule_hot_swap.old_entry_attr_ok);
    assert!(lm.rule_hot_swap.old_fd_measured);
    assert!(lm.rule_hot_swap.old_fd_continuous_read_ok);
    assert_eq!(lm.ext_enrichment.batch_items, 100);
    assert_eq!(lm.ext_enrichment.observed_scopes.len(), 5);
    assert_eq!(
        lm.ext_enrichment.unchanged_views, 5,
        "observed_scopes={:?}",
        lm.ext_enrichment.observed_scopes
    );
    assert!(lm.ext_enrichment.date_type_unchanged);
    assert!(lm.ext_enrichment.native_unchanged);
    assert!(live.peak_retiring_generations >= 1);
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
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'w1', 'Dup Test')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind) VALUES (1, 1, 'provider-a', 'trove.provider-a', 'a1', 'a1.jpg', 'image')",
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
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("dup-test".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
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
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, ext_json) VALUES (1, 'provider-a', 'trove.provider-a', 'w1', 'Big Ext', ?)",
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
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("ext-test".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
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
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: true,
        views_only: true,
        graph_only: false,
        adopt_only: false,
        space_id: Some("providers-25-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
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
            .filter(|v| v.kind == "view")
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
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: true,
        views_only: true,
        graph_only: false,
        adopt_only: false,
        space_id: Some("providers-25-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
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
            .filter(|v| v.kind == "view")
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
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: true,
        views_only: true,
        graph_only: false,
        adopt_only: false,
        space_id: Some("providers-25-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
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
    let views = library.view_store();
    for v in &third.views {
        if v.name == "date-type" || v.name == "native" {
            let plan = views
                .open_mount(v.item_id.clone().expect("view item_id"))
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
            plan: trove_host::mount::derived::mount_plan(&views.date_type, &views.date_type.root)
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
                enforce_w3_refresh: false,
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
            assert_eq!(report.sql_explain_checks.len(), 13);
            assert!(report.sql_explain_checks.iter().all(|c| c.passed));
            assert_eq!(report.observed_objects_scope, "Partial");
            assert_eq!(report.observed_imported_file_scope, "Unchanged");
            assert!(report.refresh_decision_checks.iter().any(|c| {
                c.name == "write1_objects_localized_partial"
                    && c.observed_scope == "Partial"
                    && c.expected_scope == "Partial"
                    && c.exact_new_leaf_verified == Some(true)
                    && c.enforced
                    && c.passed
                    && c.detail.contains("LocalTargets")
                    && c.detail.contains("recomputed_rows=1")
            }));
            assert!(report.refresh_decision_checks.iter().any(|c| {
                c.name == "write1_imported_file_non_local_unchanged"
                    && c.expected_scope == "Unchanged"
                    && c.observed_scope == "Unchanged"
                    && c.enforced
                    && c.passed
            }));
            assert!(
                report
                    .refresh_decision_checks
                    .iter()
                    .any(|c| c.name == "f6b101c2_native_provider_branches_independent" && c.passed)
            );
            assert!(report.refresh_decision_checks.iter().any(|c| {
                c.name == "write1_date_type_partial_new_leaf"
                    && c.dirty_subtrees == Some(0)
                    && c.exact_new_leaf_verified == Some(true)
                    && c.passed
            }));
            assert!(
                report
                    .refresh_decision_checks
                    .iter()
                    .any(|c| c.name == "f6b101c2_date_type_group_mtime_monotonic" && c.passed)
            );
            assert!(report.refresh_decision_checks.iter().any(|c| {
                c.name == "f6b101c2_native_creator_group_mtime_updated_sibling_stable" && c.passed
            }));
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

            // 1. Offline run WITHOUT `--mount-path`: `mount_hot_lookup_p99_ms` MUST be reported
            //    as unmeasured (value=None, passed=false) while CatalogStore diagnostics are recorded
            //    separately, and `gate_verdict.json` MUST still be written!
            let offline = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: verdict_offline_path.clone(),
                cas_root: Some(fx.cas_target_dir.clone()),
                space_id: None, // auto-discovered strictly from baseline snapshot
                mount_path: None,
                wide_flat_dir: None,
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
            assert!(offline.catalog_store_p99_ms.is_some());
            assert!(offline.catalog_hot_lookup_p99_ms.is_some());
            assert!(offline.catalog_hot_getattr_p99_ms.is_some());
            assert!(offline.fskit_p99_ms.is_none());
            assert!(offline.fskit_hot.is_none());
            assert!(offline.peak_rss_bytes.is_some());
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

            // 2. Passing an ordinary unmounted local directory as `--mount-path` MUST fail closed!
            let ordinary_dir = fx._dir.path().join("ordinary-local-dir");
            std::fs::create_dir_all(ordinary_dir.join("date-type/2026-12-03/other")).unwrap();
            std::fs::write(ordinary_dir.join("date-type/2026-12-03/a.mp4"), b"1").unwrap();
            let reject_err = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: fx._dir.path().join("gate_verdict_bad_mount.json"),
                cas_root: Some(fx.cas_target_dir.clone()),
                space_id: None,
                mount_path: Some(ordinary_dir),
                wide_flat_dir: None,
                nested_dirs: Vec::new(),
                live_batch_size: 2,
                ext_batch_size: 100,
                lookup_samples: 16,
                run_id: Some("test-run-bad-mount".into()),
                waives: Vec::new(),
                progress_file: None,
            })
            .await
            .expect_err("ordinary local directory must fail FSKit weftfs mount validation");
            assert!(
                reject_err.to_string().contains("weftfs"),
                "expected weftfs mount validation error, got: {reject_err}"
            );

            // 3. Offline snapshot run WITH `--cas-root` + explicit waiver for unmounted FSKit P99:
            //    all 6 offline metrics pass cleanly and `mount_hot_lookup_p99_ms` is recorded as waived.
            let verdict_path = fx._dir.path().join("gate_verdict.json");
            let verdict = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: verdict_path.clone(),
                cas_root: Some(fx.cas_target_dir.clone()),
                space_id: None,
                mount_path: None,
                wide_flat_dir: None,
                nested_dirs: Vec::new(),
                live_batch_size: 2,
                ext_batch_size: 100,
                lookup_samples: 32,
                run_id: Some("test-run-001".into()),
                waives: vec!["mount_hot_lookup_p99_ms=offline_unit_test_no_weftfs_mount".into()],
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
            assert!(verdict.fskit_p99_ms.is_none());
            assert!(verdict.fskit_hot.is_none());
            let flat = verdict.cold_flat_dir.as_ref().expect("cold_flat_dir present");
            assert!(!flat.full_path.is_empty());
            assert!(flat.auto_detected_target);
            assert!(flat.view != "date-type" || flat.path.len() > 1);
            assert!(flat.directory_entry_count.is_some_and(|n| n > 0));
            assert!(verdict.cold_nested_dirs.len() >= 2);
            assert_eq!(verdict.observed_live_refresh_scopes.len(), 5);
            assert_eq!(verdict.observed_ext_enrichment_scopes.len(), 5);
            let slow_batch = verdict
                .pure_metadata_batch
                .as_ref()
                .expect("pure_metadata_batch present");
            assert_eq!(slow_batch.batch_items, 100);
            assert_eq!(slow_batch.unchanged_views, 5);
            let switch = verdict
                .rule_hot_switch
                .as_ref()
                .expect("rule_hot_switch present");
            assert!(switch.zero_crdt_writes);
            assert!(switch.single_plugin_digest_changed);
            assert!(switch.single_plugin_cow_reused);
            assert!(switch.single_plugin_new_label_visible);
            assert!(switch.single_plugin_old_label_absent);
            assert!(switch.old_fd_continuous_read_ok);
            assert!(switch.candidate_failure_preserves_active_ok);
            assert!(verdict.peak_rss_bytes.is_some());
            assert!(verdict.peak_retiring_generations >= 1);
            assert!(
                verdict.passed,
                "expected scale-gate full with --cas-root and mount waiver to pass, failed={:?}, metrics={:#?}",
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
                if required_metric == "mount_hot_lookup_p99_ms" {
                    assert!(m.value.is_none());
                    assert!(m.waived_exception.is_some());
                } else {
                    assert!(m.value.is_some());
                }
                assert!(!m.unit.is_empty());
                assert!(!m.measurement_point.is_empty());
                assert_eq!(m.run_id, "test-run-001");
            }

            // 4. Omitting `--cas-root` MUST NOT pretend old_fd_ok = true; `rule_hot_swap_ms` fails
            //    with `old_fd=unmeasured` AND `gate_verdict.json` is still written!
            let verdict_nocas_path = fx._dir.path().join("gate_verdict_nocas.json");
            let nocas = scale_gate::run_full(ScaleGateFullArgs {
                db: fx.sqlite_path.clone(),
                output: verdict_nocas_path.clone(),
                cas_root: None,
                space_id: None,
                mount_path: None,
                wide_flat_dir: None,
                nested_dirs: Vec::new(),
                live_batch_size: 2,
                ext_batch_size: 100,
                lookup_samples: 16,
                run_id: Some("test-run-nocas".into()),
                waives: vec!["mount_hot_lookup_p99_ms=offline_unit_test_no_weftfs_mount".into()],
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
            let sample_details = scale_gate::GateVerdictDetails {
                catalog_store_p99_ms: Some(0.2),
                catalog_hot_lookup_p99_ms: Some(0.2),
                catalog_hot_getattr_p99_ms: Some(0.2),
                peak_rss_bytes: Some(100 * 1024 * 1024),
                peak_wal_bytes: 1024 * 1024,
                ..Default::default()
            };

            // Missing one metric fails.
            let missing_one = scale_gate::evaluate_gate_verdict(
                "r1".into(),
                &base_ws,
                1.0,
                full_views.clone(),
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                sample_details.clone(),
                passing_metrics[..6].to_vec(),
                &BTreeMap::new(),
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
                sample_details,
                breached.clone(),
                &BTreeMap::new(),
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
                scale_gate::GateVerdictDetails {
                    catalog_store_p99_ms: Some(0.2),
                    catalog_hot_lookup_p99_ms: Some(0.2),
                    catalog_hot_getattr_p99_ms: Some(0.2),
                    peak_rss_bytes: None,
                    peak_wal_bytes: 1024 * 1024,
                    ..Default::default()
                },
                breached,
                &waives,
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

async fn create_vnext_bundle_schema(db: &sea_orm::DatabaseConnection) -> Result<(), BoxError> {
    let ddls = [
        "CREATE TABLE provider_specs (provider_id TEXT PRIMARY KEY, spec_json TEXT NOT NULL)",
        "CREATE TABLE authors (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, account_scope TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, canonical_external_val TEXT, title TEXT NOT NULL, aliases_json TEXT, source_url TEXT, ext_json TEXT)",
        "CREATE TABLE collections (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, account_scope TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, source_url TEXT, ext_json TEXT)",
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, account_scope TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, translated_name TEXT, ext_json TEXT)",
        "CREATE TABLE works (id INTEGER PRIMARY KEY, source_provider TEXT NOT NULL, account_scope TEXT, primary_author_key TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, summary TEXT, published_ms INTEGER, published_local TEXT, published_granularity TEXT, source_url TEXT, source_host TEXT, ext_json TEXT)",
        "CREATE TABLE work_bodies (work_id INTEGER PRIMARY KEY, body_text TEXT NOT NULL, content_kind TEXT NOT NULL DEFAULT 'plain')",
        "CREATE TABLE artifacts (id INTEGER PRIMARY KEY, work_id INTEGER, source_provider TEXT NOT NULL, account_scope TEXT, member_class TEXT, single_file_target TEXT, local_member_uuid TEXT, local_target_metadata_json TEXT, promotion_evidence_json TEXT, import_day TEXT, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, title TEXT NOT NULL, original_name TEXT, media_kind TEXT NOT NULL, media_mime TEXT, media_role TEXT NOT NULL DEFAULT 'primary', page_ordinal INTEGER, width INTEGER, height INTEGER, duration_ms INTEGER, first_import_ms INTEGER, latest_import_ms INTEGER, source_url TEXT, source_host TEXT, rating100 INTEGER, collection_name TEXT, ext_json TEXT)",
        "CREATE TABLE files (id INTEGER PRIMARY KEY, artifact_id INTEGER NOT NULL, variant_key TEXT NOT NULL DEFAULT 'original', is_preferred INTEGER NOT NULL DEFAULT 1, media_role TEXT NOT NULL DEFAULT 'primary', media_mime TEXT, original_name TEXT, size_bytes INTEGER NOT NULL, blake3_hex TEXT NOT NULL, sha256_hex TEXT, source_hashes_json TEXT, width INTEGER, height INTEGER, duration_ms INTEGER, ext_json TEXT)",
        "CREATE TABLE source_locations (id INTEGER PRIMARY KEY, artifact_id INTEGER NOT NULL, source_provider TEXT NOT NULL, account_scope TEXT, root_id TEXT NOT NULL, parent_dir TEXT NOT NULL, rel_path TEXT NOT NULL, external_ns TEXT NOT NULL, external_val TEXT NOT NULL, is_current_occupant INTEGER)",
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, relation TEXT NOT NULL, from_table TEXT NOT NULL, from_id INTEGER NOT NULL, to_table TEXT NOT NULL, to_id INTEGER NOT NULL, role TEXT, props_json TEXT)",
        "CREATE TABLE ingest_ledger (id INTEGER PRIMARY KEY, provider_id TEXT NOT NULL, account_scope TEXT NOT NULL, target_key TEXT NOT NULL, version_pin TEXT, blake3_hex TEXT NOT NULL, size_bytes INTEGER NOT NULL, external_ns TEXT, external_val TEXT)",
    ];
    for ddl in ddls {
        db.execute_raw(Statement::from_string(DbBackend::Sqlite, ddl))
            .await?;
    }
    Ok(())
}

async fn child_edges_of(
    library: &Library,
    parent: &str,
    relation: &str,
) -> Vec<trove_core::library::ItemEdge> {
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                trove_core::library::ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: parent.to_owned(),
                        relation: relation.to_owned(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
            .await
            .unwrap();
        for entry in page.entries {
            if let Some(edge) = entry.edge {
                out.push(edge);
            }
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    out
}

async fn all_catalog_items(library: &Library) -> Vec<trove_core::library::Item> {
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                trove_core::library::ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: trove_core::library::ItemFilter {
                        types: vec![trove_core::library::catalog::CATALOG_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
            .await
            .unwrap();
        for entry in page.entries {
            out.push(library.get(entry.item.id).await.unwrap());
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    out
}

async fn publish_raw_file_item(
    library: &Library,
    cmd: &str,
    name: &str,
    hash: &str,
    size: u64,
    media_type: &str,
) -> (String, trove_core::library::ItemFile) {
    let item_file = trove_core::library::ItemFile {
        hash: hash.to_owned(),
        size,
        media_type: media_type.to_owned(),
    };
    let receipt = library
        .apply(
            cmd.to_owned(),
            None,
            vec![trove_core::library::ItemMutation::Create {
                temp_id: "file".into(),
                kind: trove_core::library::ItemContentKind::File,
                types: Vec::new(),
                title: name.to_owned(),
                properties: Default::default(),
                file: Some(item_file.clone()),
            }],
        )
        .await
        .unwrap();
    (receipt.created_items["file"].clone(), item_file)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unified_platform_identity_live_publish_reconciles_and_subscription_binds_cleanly() {
    use trove_core::library::catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, ExternalId,
        FILE_TYPE, RELATED_WORK_RELATION, SubscriptionConfig, SubscriptionDraft,
        SubscriptionFilters, SubscriptionKind, SubscriptionRoute, TAG_TYPE, WORK_ARTIFACT_RELATION,
        WORK_FILE_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{DEFAULT_VARIANT_KEY, SOURCE_PROVIDER},
        identity::{self, AccountScope, FileIdentity, MemberIdentity},
        projection::{PUBLICATION_PROVIDER, PublicationMetadata, PublishedFile},
    };

    let dir = tempfile::tempdir().unwrap();
    let bundle_path = dir.path().join("unified-platform.sqlite3");
    let sqlite_path = dir.path().join("target.sqlite");
    let cas_source = dir.path().join("cas-src");
    let cas_target = dir.path().join("cas-dst");
    let state_db = dir.path().join("state.sqlite");
    let (h_a, s_a) = write_cas_blob(&cas_source, b"platform-alpha-video-payload");
    let (h_c, s_c) = write_cas_blob(&cas_source, b"platform-gamma-image-payload");

    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();

    // Provider A uses bare slug `"provider-a"`; Provider C uses legacy `"trove.provider-c"`
    // prefix drift — both MUST normalize cleanly to canonical slug + `trove.<slug>` publication_provider.
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'provider-a', 'creator:1001', 'Creator Alpha'), \
         (2, 'trove.provider-c', 'trove.provider-c', 'creator:2002', 'Creator Gamma')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO tags (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'provider-a', 'ambient', 'ambient'), \
         (2, 'trove.provider-c', 'trove.provider-c', 'monochrome', 'monochrome')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, published_ms) VALUES \
         (1, 'provider-a', 'provider-a', 'post:555', 'Alpha Live Match', 1786773900000), \
         (2, 'trove.provider-c', 'trove.provider-c', 'post:777', 'Gamma Prefix Drift', 1786773900000)",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, original_name, media_kind, media_mime, media_role, first_import_ms) VALUES \
         (1, 1, 'provider-a', 'provider-a', 'post:555:video:main', 'main.mp4', 'main.mp4', 'video', 'video/mp4', 'primary', 1796270400000), \
         (2, 2, 'trove.provider-c', 'trove.provider-c', 'post:777:image:1', 'still.jpg', 'still.jpg', 'image', 'image/jpeg', 'primary', 1796270400000)",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, media_mime, original_name, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', 'video/mp4', 'main.mp4', ?, ?), \
         (2, 2, 'original', 1, 'primary', 'image/jpeg', 'still.jpg', ?, ?)",
        vec![
            (s_a as i64).into(),
            h_a.clone().into(),
            (s_c as i64).into(),
            h_c.clone().into(),
        ],
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored_by', 'works', 1, 'authors', 1, 'creator'), \
         (2, 'trove:tagged', 'works', 1, 'tags', 1, NULL), \
         (3, 'trove:authored_by', 'works', 2, 'authors', 2, 'creator'), \
         (4, 'trove:tagged', 'works', 2, 'tags', 2, NULL)",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let report = importer::run(ImportArgs {
        bundle: bundle_path,
        target: TargetArgs {
            target_sqlite: Some(sqlite_path.clone()),
            target_postgres: None,
        },
        cas_target_root: Some(cas_target),
        cas_source_roots: vec![cas_source],
        register_ready: true,
        cas_jobs: None,
        batch_size: 8,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("unified-space".into()),
        profile_name: None,
        state_db: Some(state_db),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.authors, 2);
    assert_eq!(report.counts.works, 2);
    assert_eq!(report.counts.artifacts, 2);
    assert_eq!(report.counts.files, 2);

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&sqlite_path).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "unified-space");
    let catalog = library.catalog();

    // 1. Verify BOTH `trove:source_provider` and `trove:publication_provider` on Author, Work, Tag, Artifact.
    let author_a_ext = ExternalId {
        namespace: "trove.provider-a".into(),
        value: "creator:1001".into(),
    };
    let author_c_ext = ExternalId {
        namespace: "trove.provider-c".into(),
        value: "creator:2002".into(),
    };
    let work_a_ext = ExternalId {
        namespace: "trove.provider-a".into(),
        value: "post:555".into(),
    };
    let media_a_ext = ExternalId {
        namespace: "trove.provider-a".into(),
        value: "post:555:video:main".into(),
    };
    let tag_a_ext = ExternalId {
        namespace: "trove.provider-a".into(),
        value: "ambient".into(),
    };
    let tag_c_ext = ExternalId {
        namespace: "trove.provider-c".into(),
        value: "monochrome".into(),
    };
    let expected_member_a = MemberIdentity::platform(
        "trove.provider-a",
        AccountScope::Shared,
        work_a_ext.clone(),
        media_a_ext.clone(),
    )
    .external_id()
    .unwrap();
    let expected_file_a = FileIdentity::new(expected_member_a.clone(), DEFAULT_VARIANT_KEY)
        .unwrap()
        .external_id()
        .unwrap();

    let hist_author_a = catalog
        .lookup(
            Some(AUTHOR_TYPE.into()),
            author_a_ext.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(hist_author_a.entries.len(), 1);
    let hist_author_a_id = hist_author_a.entries[0].item.id.clone();
    let author_a_item = library.get(hist_author_a_id.clone()).await.unwrap();
    assert_eq!(author_a_item.properties[SOURCE_PROVIDER], "provider-a");
    assert_eq!(
        author_a_item.properties[PUBLICATION_PROVIDER],
        "trove.provider-a"
    );

    let hist_author_c = catalog
        .lookup(
            Some(AUTHOR_TYPE.into()),
            author_c_ext.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(hist_author_c.entries.len(), 1);
    let hist_author_c_id = hist_author_c.entries[0].item.id.clone();
    let author_c_item = library.get(hist_author_c_id.clone()).await.unwrap();
    assert_eq!(author_c_item.properties[SOURCE_PROVIDER], "provider-c");
    assert_eq!(
        author_c_item.properties[PUBLICATION_PROVIDER],
        "trove.provider-c"
    );

    let hist_work_a_id = catalog
        .lookup(Some(WORK_TYPE.into()), work_a_ext.clone(), String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let work_a_item = library.get(hist_work_a_id.clone()).await.unwrap();
    assert_eq!(work_a_item.properties[SOURCE_PROVIDER], "provider-a");
    assert_eq!(
        work_a_item.properties[PUBLICATION_PROVIDER],
        "trove.provider-a"
    );

    for (tag_ext, expected_slug, expected_pub) in [
        (&tag_a_ext, "provider-a", "trove.provider-a"),
        (&tag_c_ext, "provider-c", "trove.provider-c"),
    ] {
        let tag_entry = catalog
            .lookup(Some(TAG_TYPE.into()), tag_ext.clone(), String::new(), 4)
            .await
            .unwrap();
        assert_eq!(tag_entry.entries.len(), 1);
        let tag_item = library
            .get(tag_entry.entries[0].item.id.clone())
            .await
            .unwrap();
        assert_eq!(tag_item.properties[SOURCE_PROVIDER], expected_slug);
        assert_eq!(tag_item.properties[PUBLICATION_PROVIDER], expected_pub);
    }

    let hist_artifact_a_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            expected_member_a.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let hist_file_a_id = catalog
        .lookup(
            Some(FILE_TYPE.into()),
            expected_file_a.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    // 2. Ensure subscription binds cleanly onto BOTH migrated Authors (no catalog binding conflict!).
    for (cmd, author_ext, pub_provider, expected_id, expected_slug) in [
        (
            "ensure-sub-a",
            author_a_ext.clone(),
            "trove.provider-a",
            hist_author_a_id.clone(),
            "provider-a",
        ),
        (
            "ensure-sub-c",
            author_c_ext.clone(),
            "trove.provider-c",
            hist_author_c_id.clone(),
            "provider-c",
        ),
    ] {
        let sub = catalog
            .ensure_subscription(
                cmd.into(),
                SubscriptionDraft {
                    kind: SubscriptionKind::PublicIdentity,
                    title: "Creator".into(),
                    external_id: author_ext,
                    source_provider: pub_provider.into(),
                    config: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: SubscriptionFilters::default(),
                        route_policy: SubscriptionRoute::Direct,
                        execution_node_id: "node-1".into(),
                        parent_item_id: None,
                        account_ref: None,
                        initial_window: None,
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(sub.item_id, expected_id);
        let bound = library.get(expected_id).await.unwrap();
        assert_eq!(bound.properties[SOURCE_PROVIDER], expected_slug);
        assert_eq!(bound.properties[PUBLICATION_PROVIDER], pub_provider);
    }

    // 3. Live `Catalog::project_metadata` for the same platform member hits 100% existing
    //    Author, Work, Tag, Artifact, and canonical File with ZERO duplicates!
    let (live_file_id, live_item_file) =
        publish_raw_file_item(&library, "live-file-a", "main.mp4", &h_a, s_a, "video/mp4").await;
    let live_envelope = serde_json::json!({
        "author": {"external_id": author_a_ext, "title": "Creator Alpha", "role": "creator"},
        "work": {"external_id": work_a_ext, "title": "Alpha Live Match"},
        "media": {"external_id": media_a_ext, "name": "main.mp4", "kind": "video", "mime": "video/mp4"},
        "tags": ["ambient"]
    });
    let live_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&live_envelope).unwrap()).unwrap();
    assert_eq!(
        live_meta.member_external_id("trove.provider-a").unwrap(),
        expected_member_a
    );
    catalog
        .project_metadata(
            "trove.provider-a",
            PublishedFile {
                item_id: &live_file_id,
                file: Some(&live_item_file),
                first_published_at_ms: Some(1_796_270_400_000),
                ..PublishedFile::default()
            },
            &live_meta,
        )
        .await
        .unwrap();

    // Assert zero duplicates across Author, Work, Tag, Artifact, and all edges!
    assert_eq!(
        catalog
            .lookup(Some(WORK_TYPE.into()), work_a_ext, String::new(), 10)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                expected_member_a,
                String::new(),
                10,
            )
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        catalog
            .lookup(Some(TAG_TYPE.into()), tag_a_ext, String::new(), 10)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &hist_author_a_id, AUTHORED_RELATION)
            .await
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &hist_work_a_id, WORK_ARTIFACT_RELATION)
            .await
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &hist_work_a_id, WORK_TAG_RELATION)
            .await
            .len(),
        1
    );
    let reps = child_edges_of(&library, &hist_artifact_a_id, ARTIFACT_FILE_RELATION).await;
    assert_eq!(reps.len(), 1);
    assert_eq!(
        reps[0].child, hist_file_a_id,
        "live publish must keep existing canonical File item without duplicating"
    );

    // 4. Assert ZERO `Work -> File` (`trove:file`) relation edges anywhere in the workspace,
    //    while File items retain their `trove:file` item type tag.
    let items = all_catalog_items(&library).await;
    for item in &items {
        assert!(
            child_edges_of(&library, &item.summary.id, WORK_FILE_RELATION)
                .await
                .is_empty(),
            "found forbidden Work->File relation edge on item {}",
            item.summary.id
        );
    }
    let canonical_file = library.get(hist_file_a_id).await.unwrap();
    assert!(
        canonical_file.summary.types.iter().any(|t| t == FILE_TYPE),
        "File item must retain trove:file item type tag"
    );
    assert_eq!(
        identity::parse_member_key_class(
            library.get(hist_artifact_a_id).await.unwrap().properties
                [catalog::EXTERNAL_ID_PROPERTY]
                .as_str()
                .unwrap()
        ),
        Some(identity::MemberIdentityClass::Platform)
    );
    let _ = RELATED_WORK_RELATION;
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_account_isolation_multi_path_coexistence_and_three_member_classes_identical_bytes() {
    use trove_core::library::catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE,
        LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{DEFAULT_VARIANT_KEY, EXT_PROPERTY, SOURCE_REL_PATH},
        identity::{
            self, AccountScope, FileIdentity, LocalMemberIdentity, LocalPromotionEvidence,
            MemberIdentity, MemberIdentityClass, SourceLocationIdentity,
        },
        projection::{PublicationMetadata, PublishedFile},
    };

    let dir = tempfile::tempdir().unwrap();
    let bundle_path = dir.path().join("matrix.sqlite3");
    let sqlite_path = dir.path().join("target.sqlite");
    let cas_source = dir.path().join("cas-src");
    let cas_target = dir.path().join("cas-dst");
    let state_db = dir.path().join("state.sqlite");

    // ALL FIVE members share the exact same physical payload bytes!
    let (shared_hash, shared_size) =
        write_cas_blob(&cas_source, b"identical-bytes-across-all-sources");
    let local_uuid = uuid::Uuid::now_v7().to_string();

    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();

    // Works:
    // - 1: cloud-drive acct-a work:100
    // - 2: cloud-drive acct-b work:100 (SAME ID, DIFFERENT account_scope!)
    // - 3: provider-a platform work:shared
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, account_scope, external_ns, external_val, title) VALUES \
         (1, 'cloud-drive', 'acct-a', 'trove.cloud-drive:acct-a', 'work:100', 'Cloud Clip A'), \
         (2, 'cloud-drive', 'acct-b', 'trove.cloud-drive:acct-b', 'work:100', 'Cloud Clip B'), \
         (3, 'provider-a', NULL, 'trove.provider-a', 'work:shared', 'Platform Shared Bytes')",
    ))
    .await
    .unwrap();

    // Artifacts:
    // - 1: Platform cloud-drive acct-a media:100 (will have TWO paths under same root!)
    // - 2: Platform cloud-drive acct-b media:100 (same media ID & same path, isolated by account!)
    // - 3: Platform provider-a media:shared
    // - 4: SingleFileTarget provider-b work_id=NULL (NO synthetic wrapper Work!)
    // - 5: Local unattributed work_id=NULL with durable local_member_uuid & promotion evidence!
    let evidence_json = serde_json::to_string(&LocalPromotionEvidence {
        source_url: Some("https://example.invalid/downloads/clip-42".into()),
        origin_host: Some("example.invalid".into()),
        download_client: Some("browser-ext".into()),
        original_name: Some("orig-local.mp4".into()),
        content_hash: Some(shared_hash.clone()),
    })
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, account_scope, member_class, single_file_target, local_member_uuid, promotion_evidence_json, external_ns, external_val, title, original_name, media_kind, media_mime, media_role, first_import_ms) VALUES \
         (1, 1, 'cloud-drive', 'acct-a', 'platform', NULL, NULL, NULL, 'trove.cloud-drive:acct-a', 'media:100', 'clip.mp4', 'clip.mp4', 'video', 'video/mp4', 'primary', 1796270400000), \
         (2, 2, 'cloud-drive', 'acct-b', 'platform', NULL, NULL, NULL, 'trove.cloud-drive:acct-b', 'media:100', 'clip.mp4', 'clip.mp4', 'video', 'video/mp4', 'primary', 1796270400000), \
         (3, 3, 'provider-a', NULL, 'platform', NULL, NULL, NULL, 'trove.provider-a', 'media:shared', 'plat.mp4', 'plat.mp4', 'video', 'video/mp4', 'primary', 1796270400000), \
         (4, NULL, 'provider-b', NULL, 'single_file_target', 'sft://bucket/item-42', NULL, NULL, 'trove.provider-b', 'sft://bucket/item-42', 'single.mp4', 'single.mp4', 'video', 'video/mp4', 'primary', 1796270400000), \
         (5, NULL, 'local', NULL, 'local', NULL, ?, ?, 'trove.local', 'local-row-5', 'orig-local.mp4', 'orig-local.mp4', 'video', 'video/mp4', 'primary', 1796270400000)",
        vec![local_uuid.clone().into(), evidence_json.into()],
    ))
    .await
    .unwrap();

    // 5 independent File rows all pointing to the exact same blake3 bytes.
    for fid in 1..=5_i64 {
        db.execute_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, media_mime, original_name, size_bytes, blake3_hex) VALUES \
             (?, ?, 'original', 1, 'primary', 'video/mp4', 'clip.mp4', ?, ?)",
            vec![
                fid.into(),
                fid.into(),
                (shared_size as i64).into(),
                shared_hash.clone().into(),
            ],
        ))
        .await
        .unwrap();
    }

    // Source locations:
    // - Artifact 1 (acct-a): TWO paths under the SAME `drive-root` (coexistence!)
    // - Artifact 2 (acct-b): SAME path `videos/clip.mp4` under `drive-root` (isolated by account!)
    // - Artifact 5 (local): path under `local-root`
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO source_locations (id, artifact_id, source_provider, account_scope, root_id, parent_dir, rel_path, external_ns, external_val) VALUES \
         (1, 1, 'cloud-drive', 'acct-a', 'drive-root', 'videos', 'videos/clip.mp4', 'trove.cloud-drive:acct-a', 'loc-1'), \
         (2, 1, 'cloud-drive', 'acct-a', 'drive-root', 'favorites', 'favorites/clip-copy.mp4', 'trove.cloud-drive:acct-a', 'loc-2'), \
         (3, 2, 'cloud-drive', 'acct-b', 'drive-root', 'videos', 'videos/clip.mp4', 'trove.cloud-drive:acct-b', 'loc-3'), \
         (4, 5, 'local', NULL, 'local-root', 'inbox', 'inbox/orig-local.mp4', 'trove.local', 'loc-4')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let report = importer::run(ImportArgs {
        bundle: bundle_path,
        target: TargetArgs {
            target_sqlite: Some(sqlite_path.clone()),
            target_postgres: None,
        },
        cas_target_root: Some(cas_target),
        cas_source_roots: vec![cas_source],
        register_ready: true,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("matrix-space".into()),
        profile_name: None,
        state_db: Some(state_db),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.works, 3);
    assert_eq!(report.counts.standalone_works, 2);
    assert_eq!(report.counts.artifacts, 5);
    assert_eq!(report.counts.files, 5);
    assert_eq!(report.counts.source_locations, 4);
    assert_eq!(report.cas.unique_blobs, 1);

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&sqlite_path).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "matrix-space");
    let catalog = library.catalog();

    // 1. Verify cross-account isolation (acct-a vs acct-b).
    let scope_a = AccountScope::account("acct-a").unwrap();
    let scope_b = AccountScope::account("acct-b").unwrap();
    let mem_a = MemberIdentity::platform(
        "trove.cloud-drive",
        scope_a.clone(),
        ExternalId {
            namespace: "trove.cloud-drive:acct-a".into(),
            value: "work:100".into(),
        },
        ExternalId {
            namespace: "trove.cloud-drive:acct-a".into(),
            value: "media:100".into(),
        },
    )
    .external_id()
    .unwrap();
    let mem_b = MemberIdentity::platform(
        "trove.cloud-drive",
        scope_b.clone(),
        ExternalId {
            namespace: "trove.cloud-drive:acct-b".into(),
            value: "work:100".into(),
        },
        ExternalId {
            namespace: "trove.cloud-drive:acct-b".into(),
            value: "media:100".into(),
        },
    )
    .external_id()
    .unwrap();
    assert_ne!(mem_a, mem_b);

    let art_a_id = catalog
        .lookup(Some(ARTIFACT_TYPE.into()), mem_a.clone(), String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let art_b_id = catalog
        .lookup(Some(ARTIFACT_TYPE.into()), mem_b.clone(), String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(art_a_id, art_b_id);

    let file_a_id = catalog
        .lookup(
            Some(FILE_TYPE.into()),
            FileIdentity::new(mem_a.clone(), DEFAULT_VARIANT_KEY)
                .unwrap()
                .external_id()
                .unwrap(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let file_b_id = catalog
        .lookup(
            Some(FILE_TYPE.into()),
            FileIdentity::new(mem_b.clone(), DEFAULT_VARIANT_KEY)
                .unwrap()
                .external_id()
                .unwrap(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(file_a_id, file_b_id);

    let loc_a_1 = SourceLocationIdentity::new(scope_a.clone(), "drive-root", "videos/clip.mp4")
        .unwrap()
        .external_id()
        .unwrap();
    let loc_b_1 = SourceLocationIdentity::new(scope_b, "drive-root", "videos/clip.mp4")
        .unwrap()
        .external_id()
        .unwrap();
    assert_ne!(loc_a_1, loc_b_1);
    let loc_a_id = catalog
        .lookup(Some(SOURCE_LOCATION_TYPE.into()), loc_a_1, String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let loc_b_id = catalog
        .lookup(Some(SOURCE_LOCATION_TYPE.into()), loc_b_1, String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(loc_a_id, loc_b_id);

    // 2. Verify two paths under the same root coexist on `acct-a`, and live Observe adds a 3rd!
    let a_locs = child_edges_of(&library, &art_a_id, LOCATED_AT_RELATION).await;
    assert_eq!(a_locs.len(), 2);
    let mut a_paths = BTreeSet::new();
    for edge in &a_locs {
        let loc_item = library.get(edge.child.clone()).await.unwrap();
        a_paths.insert(
            loc_item.properties[SOURCE_REL_PATH]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    assert_eq!(
        a_paths,
        BTreeSet::from([
            "favorites/clip-copy.mp4".to_owned(),
            "videos/clip.mp4".to_owned()
        ])
    );

    let (live_file_id, live_file) = publish_raw_file_item(
        &library,
        "live-cloud-a-third-path",
        "clip.mp4",
        &shared_hash,
        shared_size,
        "video/mp4",
    )
    .await;
    let live_cloud_a = PublicationMetadata::parse(
        &serde_json::to_vec(&serde_json::json!({
            "work": {"external_id": {"namespace": "trove.cloud-drive:acct-a", "value": "work:100"}, "title": "Cloud Clip A"},
            "media": {
                "external_id": {"namespace": "trove.cloud-drive:acct-a", "value": "media:100"},
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "source_rel_path": "archive/clip.mp4",
                "ext": {"root_folder_id": "drive-root"}
            },
            "account_scope": "acct-a",
            "scope_mode": "account_scoped"
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.cloud-drive",
            PublishedFile {
                item_id: &live_file_id,
                file: Some(&live_file),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &live_cloud_a,
        )
        .await
        .unwrap();
    // All 3 paths now coexist on acct-a; acct-b remains untouched with 1 location!
    assert_eq!(
        child_edges_of(&library, &art_a_id, LOCATED_AT_RELATION)
            .await
            .len(),
        3
    );
    assert_eq!(
        child_edges_of(&library, &art_b_id, LOCATED_AT_RELATION)
            .await
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &art_a_id, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        1
    );

    // 3. Verify all 3 member classes sharing identical bytes remain completely independent.
    let mem_platform = MemberIdentity::platform(
        "trove.provider-a",
        AccountScope::Shared,
        ExternalId {
            namespace: "trove.provider-a".into(),
            value: "work:shared".into(),
        },
        ExternalId {
            namespace: "trove.provider-a".into(),
            value: "media:shared".into(),
        },
    )
    .external_id()
    .unwrap();
    let mem_sft = MemberIdentity::single_file_target(
        "trove.provider-b",
        AccountScope::Shared,
        "sft://bucket/item-42",
    )
    .external_id()
    .unwrap();
    let local_ident =
        LocalMemberIdentity::from_uuid(local_uuid.clone(), Default::default()).unwrap();
    let mem_local = MemberIdentity::local(local_ident.clone())
        .external_id()
        .unwrap();

    let mut distinct_artifact_ids = BTreeSet::new();
    let mut distinct_file_ids = BTreeSet::new();
    for (mem_ext, expected_class) in [
        (&mem_platform, MemberIdentityClass::Platform),
        (&mem_sft, MemberIdentityClass::SingleFileTarget),
        (
            &mem_local,
            MemberIdentityClass::Local {
                member_uuid: local_uuid.clone(),
            },
        ),
    ] {
        let art_entry = catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                mem_ext.clone(),
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(art_entry.entries.len(), 1);
        let art_id = art_entry.entries[0].item.id.clone();
        let art_item = library.get(art_id.clone()).await.unwrap();
        assert_eq!(
            identity::parse_member_key_class(
                art_item.properties[EXTERNAL_ID_PROPERTY].as_str().unwrap()
            ),
            Some(expected_class)
        );
        let reps = child_edges_of(&library, &art_id, ARTIFACT_FILE_RELATION).await;
        assert_eq!(reps.len(), 1);
        distinct_artifact_ids.insert(art_id);
        distinct_file_ids.insert(reps[0].child.clone());
    }
    assert_eq!(distinct_artifact_ids.len(), 3);
    assert_eq!(distinct_file_ids.len(), 3);

    // Verify Local member uses canonical `local-work:<uuid>` (NOT synthetic `work:<val>`!)
    // and retains promotion evidence outside the identity key.
    let local_work = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            local_ident.work_external_id().unwrap(),
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(local_work.entries.len(), 1);
    let local_work_id = local_work.entries[0].item.id.clone();
    let local_art_edges = child_edges_of(&library, &local_work_id, WORK_ARTIFACT_RELATION).await;
    assert_eq!(local_art_edges.len(), 1);
    let local_art_item = library.get(local_art_edges[0].child.clone()).await.unwrap();
    let local_ext = local_art_item.properties[EXT_PROPERTY].as_object().unwrap();
    assert_eq!(local_ext["download_client"], "browser-ext");
    assert_eq!(local_ext["origin_host"], "example.invalid");
    assert_eq!(local_ext["promotion_content_hash"], shared_hash);

    // Live local re-import under a RENAMED filename keeps the exact same Local Artifact & Work!
    let (renamed_file_id, renamed_file) = publish_raw_file_item(
        &library,
        "live-local-renamed",
        "completely-renamed.mp4",
        &shared_hash,
        shared_size,
        "video/mp4",
    )
    .await;
    let renamed_meta = PublicationMetadata::from_local_member(
        LocalMemberIdentity::from_uuid(
            local_uuid.clone(),
            LocalPromotionEvidence {
                original_name: Some("completely-renamed.mp4".into()),
                ..Default::default()
            },
        )
        .unwrap(),
        "completely-renamed.mp4",
        &renamed_file,
        None,
    )
    .unwrap();
    catalog
        .project_metadata(
            identity::LOCAL_IMPORT_PLUGIN_ID,
            PublishedFile {
                item_id: &renamed_file_id,
                file: Some(&renamed_file),
                ..PublishedFile::default()
            },
            &renamed_meta,
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .lookup(Some(ARTIFACT_TYPE.into()), mem_local, String::new(), 10)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    let _ = catalog::WORK_FILE_RELATION;
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn related_to_classification_unclassifiable_reporting_and_retired_relation_rejection() {
    use trove_core::library::catalog::{
        RELATED_ARTIFACT_RELATION, RELATED_WORK_RELATION, RELATION_KIND_PROPERTY,
        WORK_FILE_RELATION,
    };

    let dir = tempfile::tempdir().unwrap();
    let bundle_path = dir.path().join("relations.sqlite3");
    let sqlite_path = dir.path().join("target.sqlite");
    let (h_same, s_same) = write_cas_blob(&dir.path().join("cas"), b"same-asset-proxy-bytes");
    let (h_thumb, s_thumb) = write_cas_blob(&dir.path().join("cas"), b"thumbnail-bytes");
    let (h_arch, s_arch) = write_cas_blob(&dir.path().join("cas"), b"archive-zip-bytes");
    let (h_page, s_page) = write_cas_blob(&dir.path().join("cas"), b"unpacked-page-bytes");

    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'w:1', 'Parent Work'), \
         (2, 'provider-a', 'trove.provider-a', 'w:2', 'Reply Work'), \
         (3, 'local', 'trove.local', 'local-work:3', 'Local Proxy Shell')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_role) VALUES \
         (1, 1, 'provider-a', 'trove.provider-a', 'm:1', 'main.mp4', 'video', 'primary'), \
         (2, 3, 'local', 'trove.local', 'local-member:01950000-0000-7000-8000-000000000002', 'proxy.mp4', 'video', 'primary'), \
         (3, 1, 'provider-a', 'trove.provider-a', 'm:3', 'thumb.jpg', 'image', 'thumbnail'), \
         (4, 1, 'provider-a', 'trove.provider-a', 'm:4', 'pack.zip', 'archive', 'primary'), \
         (5, 1, 'provider-a', 'trove.provider-a', 'm:5', 'page01.png', 'image', 'primary')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', ?, ?), \
         (2, 2, 'original', 1, 'primary', ?, ?), \
         (3, 3, 'original', 1, 'thumbnail', ?, ?), \
         (4, 4, 'original', 1, 'primary', ?, ?), \
         (5, 5, 'original', 1, 'primary', ?, ?)",
        vec![
            (s_same as i64).into(),
            h_same.clone().into(),
            (s_same as i64).into(),
            h_same.into(),
            (s_thumb as i64).into(),
            h_thumb.into(),
            (s_arch as i64).into(),
            h_arch.into(),
            (s_page as i64).into(),
            h_page.into(),
        ],
    ))
    .await
    .unwrap();
    // Legacy `trove:related_to` edges covering proxy bridge (by shared hash), thumbnail (by role),
    // archive source (by target archive kind), explicit work reply_to, plus ONE unclassifiable edge!
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role, props_json) VALUES \
         (1, 'trove:related_to', 'artifacts', 2, 'artifacts', 1, NULL, NULL), \
         (2, 'trove:related_to', 'artifacts', 3, 'artifacts', 1, NULL, NULL), \
         (3, 'trove:related_to', 'artifacts', 5, 'artifacts', 4, NULL, NULL), \
         (4, 'trove:related_to', 'works', 2, 'works', 1, NULL, '{\"kind\":\"reply_to\"}'), \
         (5, 'trove:related_to', 'works', 1, 'works', 2, NULL, NULL)",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let report = importer::run(ImportArgs {
        bundle: bundle_path,
        target: TargetArgs {
            target_sqlite: Some(sqlite_path.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 8,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("rel-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.edges, 4);
    assert_eq!(report.counts.related_edges_classified, 4);
    assert_eq!(report.counts.related_edges_unclassified, 1);
    assert_eq!(report.unclassified_relations.len(), 1);
    assert_eq!(report.unclassified_relations[0].edge_row_id, 5);

    // Inspect target graph: verify exact classified kinds and ZERO `trove:related_to` or `trove:file` edges!
    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&sqlite_path).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "rel-space");
    let items = all_catalog_items(&library).await;
    let mut found_artifact_kinds = BTreeSet::new();
    let mut found_work_kinds = BTreeSet::new();
    for item in &items {
        assert!(
            child_edges_of(&library, &item.summary.id, "trove:related_to")
                .await
                .is_empty()
        );
        assert!(
            child_edges_of(&library, &item.summary.id, WORK_FILE_RELATION)
                .await
                .is_empty()
        );
        for e in child_edges_of(&library, &item.summary.id, RELATED_ARTIFACT_RELATION).await {
            found_artifact_kinds.insert(
                e.properties[RELATION_KIND_PROPERTY]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        for e in child_edges_of(&library, &item.summary.id, RELATED_WORK_RELATION).await {
            found_work_kinds.insert(
                e.properties[RELATION_KIND_PROPERTY]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
    }
    assert_eq!(
        found_artifact_kinds,
        BTreeSet::from([
            "extracted_from".to_owned(),
            "proxy_of".to_owned(),
            "thumbnail_of".to_owned()
        ])
    );
    assert_eq!(found_work_kinds, BTreeSet::from(["reply_to".to_owned()]));
    owner.close().await.unwrap();

    // Negative cases: retired `trove:file` relation AND unknown relation MUST fail closed.
    for (label, bad_rel) in [
        ("retired_work_file", "trove:file"),
        ("unknown_rel", "trove:mystery_link"),
    ] {
        let bad_bundle = dir.path().join(format!("{label}.sqlite3"));
        let db = Database::connect(importer::sqlite_rwc_url(&bad_bundle).unwrap())
            .await
            .unwrap();
        create_vnext_bundle_schema(&db).await.unwrap();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
             (1, 'provider-a', 'trove.provider-a', 'w:1', 'W1'), \
             (2, 'provider-a', 'trove.provider-a', 'w:2', 'W2')",
        ))
        .await
        .unwrap();
        db.execute_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id) VALUES (1, ?, 'works', 1, 'works', 2)",
            vec![bad_rel.into()],
        ))
        .await
        .unwrap();
        db.close().await.unwrap();

        let err = importer::run(ImportArgs {
            bundle: bad_bundle,
            target: TargetArgs {
                target_sqlite: Some(dir.path().join(format!("{label}-target.sqlite"))),
                target_postgres: None,
            },
            cas_target_root: None,
            cas_source_roots: Vec::new(),
            register_ready: false,
            cas_jobs: None,
            batch_size: 8,
            checkpoint_every: 0,
            save_views: false,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some(format!("{label}-space")),
            profile_name: None,
            state_db: Some(PathBuf::from(":memory:")),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: true,
            json_report: None,
            progress_file: None,
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("retired") || err.to_string().contains("unknown"),
            "expected strict rejection for {bad_rel}, got: {err}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn privacy_guard_rejects_secrets_signed_urls_bad_bodies_and_disallowed_edge_props() {
    let dir = tempfile::tempdir().unwrap();
    let (h, s) = write_cas_blob(&dir.path().join("cas"), b"privacy-test-bytes");

    let run_expect_err = |name: &'static str, bundle: PathBuf, target: PathBuf| async move {
        let err = importer::run(ImportArgs {
            bundle,
            target: TargetArgs {
                target_sqlite: Some(target.clone()),
                target_postgres: None,
            },
            cas_target_root: None,
            cas_source_roots: Vec::new(),
            register_ready: false,
            cas_jobs: None,
            batch_size: 8,
            checkpoint_every: 0,
            save_views: false,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some(format!("priv-{name}")),
            profile_name: None,
            state_db: Some(PathBuf::from(":memory:")),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: false,
            json_report: None,
            progress_file: None,
        })
        .await
        .expect_err(&format!("expected privacy guard rejection for {name}"));
        (err.to_string(), target)
    };

    // 1. Nested secret key inside works.ext_json.
    let b1 = dir.path().join("secret-ext.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&b1).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, ext_json) VALUES (1, 'provider-a', 'trove.provider-a', 'w:1', 'Secret Ext', ?)",
        vec![serde_json::json!({"raw": {"params": {"global_file_token": "tok_secret_value"}}}).to_string().into()],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let (_, t1) = run_expect_err("secret-ext", b1, dir.path().join("t1.sqlite")).await;
    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&t1).unwrap())
        .await
        .unwrap();
    let lib = Library::local(owner.clone(), "priv-secret-ext");
    assert!(all_catalog_items(&lib).await.is_empty());
    owner.close().await.unwrap();

    // 2. Expiring signed URL in author source_url.
    let b2 = dir.path().join("signed-url.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&b2).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title, source_url) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'c:1', 'Creator', 'https://cdn.example.invalid/u?Expires=1700000000&Signature=deadbeef')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let (_, t2) = run_expect_err("signed-url", b2, dir.path().join("t2.sqlite")).await;
    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&t2).unwrap())
        .await
        .unwrap();
    let lib = Library::local(owner.clone(), "priv-signed-url");
    assert!(all_catalog_items(&lib).await.is_empty());
    owner.close().await.unwrap();

    // 3. Inline signed URL past byte 2048 in work summary (MUST reject BEFORE truncating!).
    let b3 = dir.path().join("summary-tail.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&b3).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    let poisoned_summary = format!(
        "{} https://cdn.example.invalid/v.mp4?X-Amz-Signature=deadbeef&X-Amz-Credential=abc",
        "safe text ".repeat(260)
    );
    assert!(poisoned_summary.len() > 2500);
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, summary) VALUES (1, 'provider-a', 'trove.provider-a', 'w:1', 'Long Summary', ?)",
        vec![poisoned_summary.into()],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let (_, t3) = run_expect_err("summary-tail", b3, dir.path().join("t3.sqlite")).await;
    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&t3).unwrap())
        .await
        .unwrap();
    let lib = Library::local(owner.clone(), "priv-summary-tail");
    assert!(all_catalog_items(&lib).await.is_empty());
    owner.close().await.unwrap();

    // 4. Inline `file://` URL in work_bodies MUST reject BEFORE creating `trove:work_body` item!
    let b4 = dir.path().join("bad-body.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&b4).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'w:1', 'Body Test')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO work_bodies (work_id, body_text, content_kind) VALUES (1, 'Leaked local path file:///Users/alice/private.mp4 secret_body_token', 'plain')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let (_, t4) = run_expect_err("bad-body", b4, dir.path().join("t4.sqlite")).await;
    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&t4).unwrap())
        .await
        .unwrap();
    let lib = Library::local(owner.clone(), "priv-bad-body");
    let body_items: Vec<_> = all_catalog_items(&lib)
        .await
        .into_iter()
        .filter(|i| {
            i.summary
                .types
                .iter()
                .any(|ty| ty == trove_core::library::catalog::WORK_BODY_TYPE)
        })
        .collect();
    assert!(
        body_items.is_empty(),
        "rejected work_body must never create a trove:work_body item"
    );
    owner.close().await.unwrap();

    // 5. Secret inside files.ext_json MUST fail closed (never silently dropped!).
    let b5 = dir.path().join("bad-file-ext.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&b5).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'w:1', 'W1')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind) VALUES (1, 1, 'provider-a', 'trove.provider-a', 'm:1', 'm1.mp4', 'video')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex, ext_json) VALUES (1, 1, 'original', 1, 'primary', ?, ?, ?)",
        vec![
            (s as i64).into(),
            h.into(),
            serde_json::json!({"nested": {"cookie": "sid=secret"}}).to_string().into(),
        ],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let _ = run_expect_err("bad-file-ext", b5, dir.path().join("t5.sqlite")).await;

    // 6. Disallowed edge property (`trove:variant_key` on `trove:authored`) MUST fail closed!
    let b6 = dir.path().join("bad-edge-prop.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&b6).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'c:1', 'Creator')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'w:1', 'W1')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role, props_json) VALUES \
         (1, 'trove:authored', 'authors', 1, 'works', 1, 'creator', '{\"trove:variant_key\":\"original\"}')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let _ = run_expect_err("bad-edge-prop", b6, dir.path().join("t6.sqlite")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_relation_edge_identity_post_claim_resume_batch_invariance_and_seaquery_workspace() {
    use trove_core::library::catalog::{
        AUTHORED_RELATION, LOCATED_AT_RELATION, RELATED_WORK_RELATION, RELATION_KIND_PROPERTY,
        ROLE_PROPERTY, SOURCE_PROPERTY, WORK_TAG_RELATION,
    };

    let dir = tempfile::tempdir().unwrap();
    let bundle_path = dir.path().join("resume-edges.sqlite3");
    let sqlite_path = dir.path().join("target.sqlite");
    let state_db = dir.path().join("state.sqlite");
    let (h1, s1) = write_cas_blob(&dir.path().join("cas"), b"resume-test-blob-1");

    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'c:1', 'Multi Role Author')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO tags (id, source_provider, external_ns, external_val, title) VALUES (1, 'provider-a', 'trove.provider-a', 'ambient', 'ambient')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'w:1', 'Work One'), \
         (2, 'provider-a', 'trove.provider-a', 'w:2', 'Work Two')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind) VALUES \
         (1, 1, 'provider-a', 'trove.provider-a', 'm:1', 'clip.mp4', 'video')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', ?, ?)",
        vec![(s1 as i64).into(), h1.into()],
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO source_locations (id, artifact_id, source_provider, root_id, parent_dir, rel_path, external_ns, external_val) VALUES \
         (1, 1, 'provider-a', 'root-a', 'clips', 'clips/clip.mp4', 'trove.provider-a', 'loc-1')",
    ))
    .await
    .unwrap();
    // Same `(from, to)` endpoints carrying MULTIPLE roles, MULTIPLE tag sources, and MULTIPLE relation kinds!
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role, props_json) VALUES \
         (1, 'trove:authored', 'authors', 1, 'works', 1, 'creator', NULL), \
         (2, 'trove:authored', 'authors', 1, 'works', 1, 'composer', NULL), \
         (3, 'trove:tagged', 'works', 1, 'tags', 1, NULL, '{\"trove:source\":\"provider-a\"}'), \
         (4, 'trove:tagged', 'works', 1, 'tags', 1, NULL, '{\"trove:source\":\"manual\"}'), \
         (5, 'trove:related_work', 'works', 1, 'works', 2, NULL, '{\"trove:relation_kind\":\"reply_to\"}'), \
         (6, 'trove:related_work', 'works', 1, 'works', 2, NULL, '{\"trove:relation_kind\":\"quotes\"}')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let make_args =
        |batch_size: usize, space: &str, state: &Path, bundle: &Path, target: &Path| ImportArgs {
            bundle: bundle.to_path_buf(),
            target: TargetArgs {
                target_sqlite: Some(target.to_path_buf()),
                target_postgres: None,
            },
            cas_target_root: None,
            cas_source_roots: Vec::new(),
            register_ready: false,
            cas_jobs: None,
            batch_size,
            checkpoint_every: 0,
            save_views: false,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some(space.to_owned()),
            profile_name: None,
            state_db: Some(state.to_path_buf()),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: true,
            json_report: None,
            progress_file: None,
        };

    // Run 1 with `--batch-size 4`.
    let r1 = importer::run(make_args(
        4,
        "resume-space",
        &state_db,
        &bundle_path,
        &sqlite_path,
    ))
    .await
    .unwrap();
    assert_eq!(r1.counts.edges, 6);

    // Snapshot EVERY live edge UUID and properties in the target graph & sidecar!
    let snapshot_edges = |target: PathBuf| async move {
        let owner = Owner::open_existing(&importer::sqlite_rwc_url(&target).unwrap())
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "resume-space");
        let items = all_catalog_items(&lib).await;
        let mut all_edges = BTreeMap::new();
        for item in &items {
            for rel in [
                AUTHORED_RELATION,
                WORK_TAG_RELATION,
                RELATED_WORK_RELATION,
                trove_core::library::catalog::WORK_ARTIFACT_RELATION,
                trove_core::library::catalog::ARTIFACT_FILE_RELATION,
                LOCATED_AT_RELATION,
            ] {
                for edge in child_edges_of(&lib, &item.summary.id, rel).await {
                    all_edges.insert(
                        edge.id.clone(),
                        (edge.relation, edge.parent, edge.child, edge.properties),
                    );
                }
            }
        }
        owner.close().await.unwrap();
        all_edges
    };

    let edges_before = snapshot_edges(sqlite_path.clone()).await;
    // Verify multi-role authors, multi-source tags, and multi-kind related_work are ALL preserved!
    let author_roles: BTreeSet<String> = edges_before
        .values()
        .filter(|(rel, _, _, _)| rel == AUTHORED_RELATION)
        .map(|(_, _, _, p)| p[ROLE_PROPERTY].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        author_roles,
        BTreeSet::from(["composer".to_owned(), "creator".to_owned()])
    );
    let tag_sources: BTreeSet<String> = edges_before
        .values()
        .filter(|(rel, _, _, _)| rel == WORK_TAG_RELATION)
        .map(|(_, _, _, p)| p[SOURCE_PROPERTY].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        tag_sources,
        BTreeSet::from(["manual".to_owned(), "trove.provider-a".to_owned()])
    );
    let work_rel_kinds: BTreeSet<String> = edges_before
        .values()
        .filter(|(rel, _, _, _)| rel == RELATED_WORK_RELATION)
        .map(|(_, _, _, p)| p[RELATION_KIND_PROPERTY].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        work_rel_kinds,
        BTreeSet::from(["quotes".to_owned(), "reply_to".to_owned()])
    );

    let read_sidecar_edge_map = |state_path: &Path| -> BTreeMap<i64, String> {
        let conn = rusqlite::Connection::open(state_path).unwrap();
        let mut stmt = conn
            .prepare("SELECT edge_row_id, edge_id FROM edge_map ORDER BY edge_row_id")
            .unwrap();
        stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    let sidecar_edges_before = read_sidecar_edge_map(&state_db);
    assert_eq!(sidecar_edges_before.len(), 6);

    // Simulate crash AFTER target commit BEFORE sidecar flush: wipe half of sidecar maps!
    {
        let conn = rusqlite::Connection::open(&state_db).unwrap();
        conn.execute("DELETE FROM edge_map WHERE edge_row_id IN (2, 4, 5, 6)", [])
            .unwrap();
        conn.execute("DELETE FROM internal_edge_map", []).unwrap();
        conn.execute(
            "DELETE FROM item_map WHERE tbl IN ('files', 'source_locations')",
            [],
        )
        .unwrap();
    }

    // Resume with DIFFERENT `--batch-size 1` AND again with `--batch-size 17`!
    for resume_batch in [1usize, 17usize] {
        let resumed = importer::run(make_args(
            resume_batch,
            "resume-space",
            &state_db,
            &bundle_path,
            &sqlite_path,
        ))
        .await
        .unwrap();
        assert_eq!(resumed.counts.edges, 0);
        assert_eq!(resumed.counts.files, 0);
        assert_eq!(resumed.counts.source_locations, 0);
        let edges_after = snapshot_edges(sqlite_path.clone()).await;
        assert_eq!(
            edges_before, edges_after,
            "resuming with batch_size={resume_batch} must preserve byte-identical edge UUIDs and properties"
        );
        let sidecar_edges_after = read_sidecar_edge_map(&state_db);
        assert_eq!(
            sidecar_edges_before, sidecar_edges_after,
            "sidecar edge_map must recover byte-identical edge UUIDs after crash-before-sidecar"
        );
    }

    // Verify resume NEVER skips linking an unclaimed edge when the target item already exists:
    // unlink the single `located_at` edge in target DB & remove its sidecar entry, then resume!
    {
        let located_edge_id = edges_before
            .iter()
            .find(|(_, (rel, _, _, _))| rel == LOCATED_AT_RELATION)
            .map(|(id, _)| id.clone())
            .unwrap();
        let owner = Owner::open_existing(&importer::sqlite_rwc_url(&sqlite_path).unwrap())
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "resume-space");
        lib.apply(
            "test-unlink-located-at".into(),
            None,
            vec![trove_core::library::ItemMutation::Unlink {
                edge_id: located_edge_id,
            }],
        )
        .await
        .unwrap();
        owner.close().await.unwrap();
        let conn = rusqlite::Connection::open(&state_db).unwrap();
        conn.execute(
            "DELETE FROM internal_edge_map WHERE kind = 'located_at'",
            [],
        )
        .unwrap();
        conn.execute("DELETE FROM item_map WHERE tbl = 'source_locations'", [])
            .unwrap();
    }
    let repaired = importer::run(make_args(
        2,
        "resume-space",
        &state_db,
        &bundle_path,
        &sqlite_path,
    ))
    .await
    .unwrap();
    // SourceLocation item was reused (0 newly created), while the missing `located_at` edge was re-linked!
    assert_eq!(repaired.counts.source_locations, 0);
    let edges_repaired = snapshot_edges(sqlite_path.clone()).await;
    assert_eq!(
        edges_repaired
            .values()
            .filter(|(rel, _, _, _)| rel == LOCATED_AT_RELATION)
            .count(),
        1,
        "resume must link missing edge even when target item already exists"
    );

    // Strict resume fingerprint rejections:
    // (1) Mismatched `space_id`
    let err_space = importer::run(make_args(
        4,
        "other-space",
        &state_db,
        &bundle_path,
        &sqlite_path,
    ))
    .await
    .unwrap_err();
    assert!(
        err_space.to_string().contains("space_id"),
        "expected space_id fingerprint error, got: {err_space}"
    );

    // (2) Mismatched `target_epoch` (fresh target DB with same space_id!)
    let fresh_target = dir.path().join("fresh-epoch-target.sqlite");
    let err_epoch = importer::run(make_args(
        4,
        "resume-space",
        &state_db,
        &bundle_path,
        &fresh_target,
    ))
    .await
    .unwrap_err();
    assert!(
        err_epoch.to_string().contains("target_epoch"),
        "expected target_epoch fingerprint error, got: {err_epoch}"
    );

    // (3) Mismatched `bundle_sha256` (mutated bundle file!)
    let mutated_bundle = dir.path().join("mutated-bundle.sqlite3");
    std::fs::copy(&bundle_path, &mutated_bundle).unwrap();
    {
        let conn = rusqlite::Connection::open(&mutated_bundle).unwrap();
        conn.execute("UPDATE works SET title = 'Mutated' WHERE id = 1", [])
            .unwrap();
    }
    let err_bundle = importer::run(make_args(
        4,
        "resume-space",
        &state_db,
        &mutated_bundle,
        &sqlite_path,
    ))
    .await
    .unwrap_err();
    assert!(
        err_bundle.to_string().contains("bundle_sha256"),
        "expected bundle_sha256 fingerprint error, got: {err_bundle}"
    );

    // SeaQuery `resolve_existing_space` verification:
    // (a) Multiple workspaces in `sqlite_path` (we created `resume-space` + `other-space`) MUST fail closed!
    let target_url = importer::sqlite_rwc_url(&sqlite_path).unwrap();
    let multi_err = importer::resolve_existing_space(&target_url)
        .await
        .unwrap_err();
    assert!(
        multi_err.to_string().contains("multiple trove workspaces"),
        "expected multi-workspace error, got: {multi_err}"
    );
    // (b) Single workspace in `fresh_target` resolves uniquely.
    let single_url = importer::sqlite_rwc_url(&fresh_target).unwrap();
    assert_eq!(
        importer::resolve_existing_space(&single_url)
            .await
            .unwrap()
            .as_deref(),
        Some("resume-space")
    );
    // (c) Missing schema / DB error propagates loudly instead of returning Ok(None)!
    let empty_non_trove = dir.path().join("non-trove.sqlite");
    let _ = rusqlite::Connection::open(&empty_non_trove).unwrap();
    assert!(
        importer::resolve_existing_space(&importer::sqlite_rwc_url(&empty_non_trove).unwrap())
            .await
            .is_err(),
        "resolve_existing_space must propagate DB errors instead of swallowing them"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_private_work_author_scope_isolation_and_mismatch_rejection() {
    use trove_core::library::catalog::{
        ARTIFACT_TYPE, AUTHORED_RELATION, ExternalId, PUBLIC_IDENTITY_TYPE, WORK_TYPE,
        identity::{self, AccountScope, MemberIdentity},
        projection::{PublicationMetadata, PublishedFile},
    };

    let dir = tempfile::tempdir().unwrap();
    let (h1, s1) = write_cas_blob(&dir.path().join("cas-src"), b"acct-1-video-bytes");
    let (h2, s2) = write_cas_blob(&dir.path().join("cas-src"), b"acct-2-video-bytes");

    // 1. Valid account-private Works, Authors, Artifacts, and SourceLocations in two accounts
    // sharing the EXACT same raw external_ns ('trove.cloud-drive') and raw external_val.
    let bundle_ok = dir.path().join("scoped-ok.sqlite3");
    let target_ok = dir.path().join("scoped-ok-target.sqlite");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_ok).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, account_scope, external_ns, external_val, title) VALUES \
         (1, 'cloud-drive', 'acct-1', 'trove.cloud-drive', 'creator:same', 'Owner A'), \
         (2, 'cloud-drive', 'acct-2', 'trove.cloud-drive', 'creator:same', 'Owner B')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, account_scope, external_ns, external_val, title) VALUES \
         (1, 'cloud-drive', 'acct-1', 'trove.cloud-drive', 'work:same', 'Private Work 1'), \
         (2, 'cloud-drive', 'acct-2', 'trove.cloud-drive', 'work:same', 'Private Work 2')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, account_scope, member_class, external_ns, external_val, title, media_kind, media_role) VALUES \
         (1, 1, 'cloud-drive', 'acct-1', 'platform', 'trove.cloud-drive', 'media:same', 'clip.mp4', 'video', 'primary'), \
         (2, 2, 'cloud-drive', 'acct-2', 'platform', 'trove.cloud-drive', 'media:same', 'clip.mp4', 'video', 'primary')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, media_mime, original_name, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', 'video/mp4', 'clip.mp4', ?, ?), \
         (2, 2, 'original', 1, 'primary', 'video/mp4', 'clip.mp4', ?, ?)",
        vec![
            (s1 as i64).into(),
            h1.clone().into(),
            (s2 as i64).into(),
            h2.clone().into(),
        ],
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored_by', 'works', 1, 'authors', 1, 'creator'), \
         (2, 'trove:authored_by', 'works', 2, 'authors', 2, 'creator')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let report = importer::run(ImportArgs {
        bundle: bundle_ok,
        target: TargetArgs {
            target_sqlite: Some(target_ok.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 8,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("scoped-ok".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.authors, 2);
    assert_eq!(report.counts.works, 2);
    assert_eq!(report.counts.artifacts, 2);

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&target_ok).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "scoped-ok");
    let catalog = library.catalog();
    let scope1 = AccountScope::account("acct-1").unwrap();
    let scope2 = AccountScope::account("acct-2").unwrap();
    let raw_author = ExternalId {
        namespace: "trove.cloud-drive".into(),
        value: "creator:same".into(),
    };
    let raw_work = ExternalId {
        namespace: "trove.cloud-drive".into(),
        value: "work:same".into(),
    };
    let a1_ext =
        identity::scoped_author_external_id("trove.cloud-drive", &scope1, &raw_author).unwrap();
    let a2_ext =
        identity::scoped_author_external_id("trove.cloud-drive", &scope2, &raw_author).unwrap();
    let w1_ext =
        identity::scoped_work_external_id("trove.cloud-drive", &scope1, &raw_work).unwrap();
    let w2_ext =
        identity::scoped_work_external_id("trove.cloud-drive", &scope2, &raw_work).unwrap();
    assert_ne!(a1_ext, a2_ext);
    assert_ne!(w1_ext, w2_ext);

    let a1_id = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            a1_ext.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let a2_id = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            a2_ext.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(a1_id, a2_id);

    let w1_id = catalog
        .lookup(Some(WORK_TYPE.into()), w1_ext.clone(), String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let w2_id = catalog
        .lookup(Some(WORK_TYPE.into()), w2_ext.clone(), String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(w1_id, w2_id);

    // Live Catalog::project_metadata with account_scope="acct-1" merges cleanly into the exact
    // acct-1 Author, Work, and Artifact without duplicating anything or touching acct-2.
    let (live_file_id, live_file) = publish_raw_file_item(
        &library,
        "live-acct-1-merge",
        "clip.mp4",
        &h1,
        s1,
        "video/mp4",
    )
    .await;
    let live_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&serde_json::json!({
            "authors": [{"external_id": {"namespace": "trove.cloud-drive", "value": "creator:same"}, "title": "Owner A", "role": "creator"}],
            "work": {"external_id": {"namespace": "trove.cloud-drive", "value": "work:same"}, "title": "Private Work 1"},
            "media": {
                "external_id": {"namespace": "trove.cloud-drive", "value": "media:same"},
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4"
            },
            "account_scope": "acct-1",
            "scope_mode": "account_scoped"
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.cloud-drive",
            PublishedFile {
                item_id: &live_file_id,
                file: Some(&live_file),
                account_scope: Some("acct-1"),
                ..PublishedFile::default()
            },
            &live_meta,
        )
        .await
        .unwrap();

    assert_eq!(
        catalog
            .lookup(Some(PUBLIC_IDENTITY_TYPE.into()), a1_ext, String::new(), 8)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        catalog
            .lookup(Some(WORK_TYPE.into()), w1_ext, String::new(), 8)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    let mem1 = MemberIdentity::platform(
        "trove.cloud-drive",
        scope1,
        ExternalId {
            namespace: "trove.cloud-drive".into(),
            value: "work:same".into(),
        },
        ExternalId {
            namespace: "trove.cloud-drive".into(),
            value: "media:same".into(),
        },
    )
    .external_id()
    .unwrap();
    assert_eq!(
        catalog
            .lookup(Some(ARTIFACT_TYPE.into()), mem1, String::new(), 8)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &a1_id, AUTHORED_RELATION)
            .await
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &a2_id, AUTHORED_RELATION)
            .await
            .len(),
        1
    );
    owner.close().await.unwrap();

    // 2. Reject mismatched scopes: (a) scoped Artifact on shared Work, (b) mismatched Work vs Artifact,
    // (c) mismatched Author vs Work edge, (d) mismatched SourceLocation vs Artifact.
    let cases: [(&str, &str); 4] = [
        (
            "scoped_art_on_shared_work",
            "INSERT INTO works (id, source_provider, account_scope, external_ns, external_val, title) VALUES (1, 'cloud-drive', NULL, 'trove.cloud-drive', 'w:1', 'Shared'); \
             INSERT INTO artifacts (id, work_id, source_provider, account_scope, member_class, external_ns, external_val, title, media_kind, media_role) VALUES (1, 1, 'cloud-drive', 'acct-1', 'platform', 'trove.cloud-drive:acct-1', 'm:1', 'clip.mp4', 'video', 'primary');",
        ),
        (
            "cross_account_art_on_work",
            "INSERT INTO works (id, source_provider, account_scope, external_ns, external_val, title) VALUES (1, 'cloud-drive', 'acct-1', 'trove.cloud-drive:acct-1', 'w:1', 'Acct1'); \
             INSERT INTO artifacts (id, work_id, source_provider, account_scope, member_class, external_ns, external_val, title, media_kind, media_role) VALUES (1, 1, 'cloud-drive', 'acct-2', 'platform', 'trove.cloud-drive:acct-2', 'm:1', 'clip.mp4', 'video', 'primary');",
        ),
        (
            "cross_account_author_work_edge",
            "INSERT INTO authors (id, source_provider, account_scope, external_ns, external_val, title) VALUES (1, 'cloud-drive', 'acct-2', 'trove.cloud-drive:acct-2', 'a:1', 'Author2'); \
             INSERT INTO works (id, source_provider, account_scope, external_ns, external_val, title) VALUES (1, 'cloud-drive', 'acct-1', 'trove.cloud-drive:acct-1', 'w:1', 'Work1'); \
             INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES (1, 'trove:authored_by', 'works', 1, 'authors', 1, 'creator');",
        ),
        (
            "cross_account_location_on_art",
            "INSERT INTO works (id, source_provider, account_scope, external_ns, external_val, title) VALUES (1, 'cloud-drive', 'acct-1', 'trove.cloud-drive:acct-1', 'w:1', 'Work1'); \
             INSERT INTO artifacts (id, work_id, source_provider, account_scope, member_class, external_ns, external_val, title, media_kind, media_role) VALUES (1, 1, 'cloud-drive', 'acct-1', 'platform', 'trove.cloud-drive:acct-1', 'm:1', 'clip.mp4', 'video', 'primary'); \
             INSERT INTO source_locations (id, artifact_id, source_provider, account_scope, root_id, parent_dir, rel_path, external_ns, external_val) VALUES (1, 1, 'cloud-drive', 'acct-2', 'root-1', 'dir', 'dir/clip.mp4', 'trove.cloud-drive:acct-2', 'loc:1');",
        ),
    ];

    for (label, sql) in cases {
        let bpath = dir.path().join(format!("{label}.sqlite3"));
        let db = Database::connect(importer::sqlite_rwc_url(&bpath).unwrap())
            .await
            .unwrap();
        create_vnext_bundle_schema(&db).await.unwrap();
        for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            db.execute_raw(Statement::from_string(DbBackend::Sqlite, stmt))
                .await
                .unwrap();
        }
        db.close().await.unwrap();
        let err = importer::run(ImportArgs {
            bundle: bpath,
            target: TargetArgs {
                target_sqlite: Some(dir.path().join(format!("{label}-target.sqlite"))),
                target_postgres: None,
            },
            cas_target_root: None,
            cas_source_roots: Vec::new(),
            register_ready: false,
            cas_jobs: None,
            batch_size: 8,
            checkpoint_every: 0,
            save_views: false,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some(format!("scope-err-{label}")),
            profile_name: None,
            state_db: Some(PathBuf::from(":memory:")),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: true,
            json_report: None,
            progress_file: None,
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("account scope"),
            "expected account scope conflict for {label}, got: {err}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_member_target_metadata_matches_live_local_import_and_rejects_unpersisted() {
    use trove_core::library::catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE,
        identity::{self, LocalPromotionEvidence},
        projection::{LocalCompanionRole, LocalTargetMetadata, PublicationMetadata, PublishedFile},
    };

    let dir = tempfile::tempdir().unwrap();
    let (h_vid, s_vid) = write_cas_blob(&dir.path().join("cas"), b"local-video-payload");
    let (h_sub, s_sub) = write_cas_blob(
        &dir.path().join("cas"),
        b"WEBVTT\n00:00.000 --> 00:01.000\nHi\n",
    );

    let primary_uuid = uuid::Uuid::now_v7().to_string();
    let sub_uuid = uuid::Uuid::now_v7().to_string();
    let primary_target = LocalTargetMetadata::from_uuid(
        primary_uuid.clone(),
        LocalPromotionEvidence {
            original_name: Some("movie.mp4".into()),
            content_hash: Some(h_vid.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let primary_work_ext = primary_target.local_member.work_external_id().unwrap();
    let sub_target = LocalTargetMetadata::from_uuid(
        sub_uuid.clone(),
        LocalPromotionEvidence {
            original_name: Some("movie.vtt".into()),
            content_hash: Some(h_sub.clone()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_work_external_id(primary_work_ext.clone())
    .unwrap()
    .with_companion(LocalCompanionRole::Subtitle);

    let bundle = dir.path().join("local-target.sqlite3");
    let target = dir.path().join("local-target-db.sqlite");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, member_class, local_target_metadata_json, external_ns, external_val, title, original_name, media_kind, media_mime, media_role) VALUES \
         (1, NULL, 'local', 'local', ?, 'weft.local-import', 'ignored-legacy-slug-1', 'movie.mp4', 'movie.mp4', 'video', 'video/mp4', 'primary'), \
         (2, NULL, 'local', 'local', ?, 'weft.local-import', 'ignored-legacy-slug-2', 'movie.vtt', 'movie.vtt', 'document', 'text/vtt', 'attachment')",
        vec![
            serde_json::to_string(&primary_target).unwrap().into(),
            serde_json::to_string(&sub_target).unwrap().into(),
        ],
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, media_mime, original_name, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', 'video/mp4', 'movie.mp4', ?, ?), \
         (2, 2, 'original', 1, 'subtitle', 'text/vtt', 'movie.vtt', ?, ?)",
        vec![
            (s_vid as i64).into(),
            h_vid.clone().into(),
            (s_sub as i64).into(),
            h_sub.clone().into(),
        ],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let report = importer::run(ImportArgs {
        bundle,
        target: TargetArgs {
            target_sqlite: Some(target.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 1, // Exercise cross-batch shared standalone local work!
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("local-target-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.standalone_works, 1);
    assert_eq!(report.counts.artifacts, 2);
    assert_eq!(report.counts.files, 2);

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&target).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "local-target-space");
    let catalog = library.catalog();

    // Both artifacts attach to the SINGLE canonical local Work with SOURCE_PROPERTY = "weft.local-import".
    let work_id = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            primary_work_ext.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let has_art_edges = child_edges_of(&library, &work_id, WORK_ARTIFACT_RELATION).await;
    assert_eq!(has_art_edges.len(), 2);
    for e in &has_art_edges {
        assert_eq!(
            e.properties.get(SOURCE_PROPERTY).and_then(|v| v.as_str()),
            Some(identity::LOCAL_IMPORT_PLUGIN_ID)
        );
    }

    // Live `PublicationMetadata::from_target(weft.local-import, ...)` + `target_member_external_id`
    // matches the exact imported Work, Artifact, and File with ZERO duplicates.
    let target_bytes = serde_json::to_vec(&primary_target).unwrap();
    let live_member_ext = PublicationMetadata::target_member_external_id(
        identity::LOCAL_IMPORT_PLUGIN_ID,
        "local-target-1",
        &target_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        live_member_ext,
        identity::local_member_external_id(&primary_uuid).unwrap()
    );
    let (live_file_id, live_file) = publish_raw_file_item(
        &library,
        "live-local-reimport",
        "renamed-movie.mp4",
        &h_vid,
        s_vid,
        "video/mp4",
    )
    .await;
    let live_meta = PublicationMetadata::from_target(
        identity::LOCAL_IMPORT_PLUGIN_ID,
        "local-target-1",
        "renamed-movie.mp4",
        &live_file,
        None,
        &target_bytes,
    )
    .unwrap();
    catalog
        .project_metadata(
            identity::LOCAL_IMPORT_PLUGIN_ID,
            PublishedFile {
                item_id: &live_file_id,
                file: Some(&live_file),
                ..PublishedFile::default()
            },
            &live_meta,
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                live_member_ext,
                String::new(),
                8
            )
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        child_edges_of(&library, &work_id, WORK_ARTIFACT_RELATION)
            .await
            .len(),
        2
    );
    let primary_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            identity::local_member_external_id(&primary_uuid).unwrap(),
            String::new(),
            4,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_eq!(
        child_edges_of(&library, &primary_art_id, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        1
    );
    owner.close().await.unwrap();

    // Reject local rows missing persisted UUID and local rows with member_class='single_file_target'.
    for (label, sql) in [
        (
            "local_missing_uuid",
            "INSERT INTO artifacts (id, work_id, source_provider, member_class, external_ns, external_val, title, media_kind, media_role) VALUES \
             (1, NULL, 'local', 'local', 'trove.local', 'path-slug-without-uuid', 'clip.mp4', 'video', 'primary')",
        ),
        (
            "local_single_file_target",
            "INSERT INTO artifacts (id, work_id, source_provider, member_class, single_file_target, external_ns, external_val, title, media_kind, media_role) VALUES \
             (1, NULL, 'local', 'single_file_target', '/Users/alice/clip.mp4', 'trove.local', 'local-sft', 'clip.mp4', 'video', 'primary')",
        ),
    ] {
        let bad_bundle = dir.path().join(format!("{label}.sqlite3"));
        let db = Database::connect(importer::sqlite_rwc_url(&bad_bundle).unwrap())
            .await
            .unwrap();
        create_vnext_bundle_schema(&db).await.unwrap();
        db.execute_raw(Statement::from_string(DbBackend::Sqlite, sql))
            .await
            .unwrap();
        db.close().await.unwrap();
        assert!(
            importer::run(ImportArgs {
                bundle: bad_bundle,
                target: TargetArgs {
                    target_sqlite: Some(dir.path().join(format!("{label}-target.sqlite"))),
                    target_postgres: None,
                },
                cas_target_root: None,
                cas_source_roots: Vec::new(),
                register_ready: false,
                cas_jobs: None,
                batch_size: 4,
                checkpoint_every: 0,
                save_views: false,
                views_only: false,
                graph_only: false,
                adopt_only: false,
                space_id: Some(label.into()),
                profile_name: None,
                state_db: Some(PathBuf::from(":memory:")),
                creator_aliases: None,
                require_canonical_creators: false,
                skip_search_rebuild: true,
                json_report: None,
                progress_file: None,
            })
            .await
            .is_err(),
            "expected strict rejection for {label}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_location_enforces_single_active_occupant_per_coordinate() {
    use trove_core::library::catalog::{
        LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE,
        identity::{AccountScope, SourceLocationIdentity},
    };

    let dir = tempfile::tempdir().unwrap();

    // Case A & B: conflicting active occupants (implicit NULL or explicit duplicate 1) MUST fail closed.
    for (label, occ_sql) in [
        (
            "implicit_conflict",
            "(1, 1, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-1', NULL), \
             (2, 2, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-2', NULL)",
        ),
        (
            "duplicate_active_flag",
            "(1, 1, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-1', 1), \
             (2, 2, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-2', 1)",
        ),
    ] {
        let bundle = dir.path().join(format!("{label}.sqlite3"));
        let db = Database::connect(importer::sqlite_rwc_url(&bundle).unwrap())
            .await
            .unwrap();
        create_vnext_bundle_schema(&db).await.unwrap();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
             (1, 'cloud-drive', 'trove.cloud-drive', 'w:1', 'W1'), \
             (2, 'cloud-drive', 'trove.cloud-drive', 'w:2', 'W2')",
        ))
        .await
        .unwrap();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_role) VALUES \
             (1, 1, 'cloud-drive', 'trove.cloud-drive', 'm:1', 'a.mp4', 'video', 'primary'), \
             (2, 2, 'cloud-drive', 'trove.cloud-drive', 'm:2', 'b.mp4', 'video', 'primary')",
        ))
        .await
        .unwrap();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            format!(
                "INSERT INTO source_locations (id, artifact_id, source_provider, account_scope, root_id, parent_dir, rel_path, external_ns, external_val, is_current_occupant) VALUES {occ_sql}"
            ),
        ))
        .await
        .unwrap();
        db.close().await.unwrap();
        let err = importer::run(ImportArgs {
            bundle,
            target: TargetArgs {
                target_sqlite: Some(dir.path().join(format!("{label}-target.sqlite"))),
                target_postgres: None,
            },
            cas_target_root: None,
            cas_source_roots: Vec::new(),
            register_ready: false,
            cas_jobs: None,
            batch_size: 4,
            checkpoint_every: 0,
            save_views: false,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some(label.into()),
            profile_name: None,
            state_db: Some(PathBuf::from(":memory:")),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: true,
            json_report: None,
            progress_file: None,
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("conflicting active source_location"),
            "expected occupant conflict for {label}, got: {err}"
        );
    }

    // Case C: explicit current occupant (0 vs 1) binds ONLY the current occupant (artifact 2).
    let bundle_ok = dir.path().join("explicit-occupant.sqlite3");
    let target_ok = dir.path().join("explicit-occupant-target.sqlite");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_ok).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'cloud-drive', 'trove.cloud-drive', 'w:1', 'W1'), \
         (2, 'cloud-drive', 'trove.cloud-drive', 'w:2', 'W2')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_role) VALUES \
         (1, 1, 'cloud-drive', 'trove.cloud-drive', 'm:1', 'old.mp4', 'video', 'primary'), \
         (2, 2, 'cloud-drive', 'trove.cloud-drive', 'm:2', 'new.mp4', 'video', 'primary')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO source_locations (id, artifact_id, source_provider, account_scope, root_id, parent_dir, rel_path, external_ns, external_val, is_current_occupant) VALUES \
         (1, 1, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-1', 0), \
         (2, 2, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-2', 1)",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    let report = importer::run(ImportArgs {
        bundle: bundle_ok,
        target: TargetArgs {
            target_sqlite: Some(target_ok.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("occ-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.source_locations, 1);

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&target_ok).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "occ-space");
    let loc_ext = SourceLocationIdentity::new(AccountScope::Shared, "root-1", "dir/shared.mp4")
        .unwrap()
        .external_id()
        .unwrap();
    let loc_id = library
        .catalog()
        .lookup(Some(SOURCE_LOCATION_TYPE.into()), loc_ext, String::new(), 4)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let parents = library
        .query(
            trove_core::library::ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: loc_id,
                    relation: LOCATED_AT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 1);
    assert_eq!(parents.entries[0].item.title, "new.mp4");
    owner.close().await.unwrap();

    // Case D: a second bundle attempting to bind Artifact 3 to the already-occupied coordinate MUST fail closed.
    let bundle_second = dir.path().join("second-occupant.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle_second).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES (3, 'cloud-drive', 'trove.cloud-drive', 'w:3', 'W3')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_role) VALUES (3, 3, 'cloud-drive', 'trove.cloud-drive', 'm:3', 'intruder.mp4', 'video', 'primary')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO source_locations (id, artifact_id, source_provider, account_scope, root_id, parent_dir, rel_path, external_ns, external_val, is_current_occupant) VALUES \
         (3, 3, 'cloud-drive', NULL, 'root-1', 'dir', 'dir/shared.mp4', 'trove.cloud-drive', 'loc-3', 1)",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();
    let err = importer::run(ImportArgs {
        bundle: bundle_second,
        target: TargetArgs {
            target_sqlite: Some(target_ok),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("occ-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("already occupied"),
        "expected existing target occupant error, got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_key_claims_dedupe_across_batches_and_reject_ambiguous_target() {
    use trove_core::library::catalog::{
        ARTIFACT_TYPE, ExternalId, PUBLIC_IDENTITY_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::ALIASES_PROPERTY,
        identity::{AccountScope, MemberIdentity},
        record_mutation,
    };

    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("dedupe-canonical.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    // Pairs of rows using bare slug `alpha` and prefixed `trove.alpha` with identical external_val.
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title, aliases_json) VALUES \
         (1, 'alpha', 'alpha', 'creator:42', 'Alpha Creator', '[\"alias_one\"]'), \
         (2, 'trove.alpha', 'trove.alpha', 'creator:42', 'Alpha Creator', '[\"alias_two\"]')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'alpha', 'alpha', 'work:42', 'Alpha Work'), \
         (2, 'trove.alpha', 'trove.alpha', 'work:42', 'Alpha Work')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_role) VALUES \
         (1, 1, 'alpha', 'alpha', 'media:42', 'alpha.mp4', 'video', 'primary'), \
         (2, 2, 'trove.alpha', 'trove.alpha', 'media:42', 'alpha.mp4', 'video', 'primary')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored_by', 'works', 1, 'authors', 1, 'creator'), \
         (2, 'trove:authored_by', 'works', 2, 'authors', 2, 'creator')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    // Verify BOTH batch_size=1 (cross-batch claiming) and batch_size=16 (in-batch claiming)
    // emit ZERO duplicate catalog records on a fresh target.
    for batch_size in [1usize, 16usize] {
        let target = dir.path().join(format!("dedupe-bs-{batch_size}.sqlite"));
        let report = importer::run(ImportArgs {
            bundle: bundle.clone(),
            target: TargetArgs {
                target_sqlite: Some(target.clone()),
                target_postgres: None,
            },
            cas_target_root: None,
            cas_source_roots: Vec::new(),
            register_ready: false,
            cas_jobs: None,
            batch_size,
            checkpoint_every: 0,
            save_views: false,
            views_only: false,
            graph_only: false,
            adopt_only: false,
            space_id: Some(format!("dedupe-{batch_size}")),
            profile_name: None,
            state_db: Some(PathBuf::from(":memory:")),
            creator_aliases: None,
            require_canonical_creators: false,
            skip_search_rebuild: true,
            json_report: None,
            progress_file: None,
        })
        .await
        .unwrap();
        assert_eq!(report.counts.authors, 1, "batch_size={batch_size}");
        assert_eq!(report.counts.works, 1, "batch_size={batch_size}");
        assert_eq!(report.counts.artifacts, 1, "batch_size={batch_size}");
        assert_eq!(report.counts.edges, 1, "batch_size={batch_size}");

        let owner = Owner::open_existing(&importer::sqlite_rwc_url(&target).unwrap())
            .await
            .unwrap();
        let library = Library::local(owner.clone(), format!("dedupe-{batch_size}"));
        let catalog = library.catalog();
        let author_page = catalog
            .lookup(
                Some(PUBLIC_IDENTITY_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "creator:42".into(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(author_page.entries.len(), 1);
        let author_item = library
            .get(author_page.entries[0].item.id.clone())
            .await
            .unwrap();
        let aliases: Vec<&str> = author_item.properties[ALIASES_PROPERTY]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert_eq!(aliases, vec!["alias_one", "alias_two"]);

        let work_page = catalog
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "work:42".into(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(work_page.entries.len(), 1);
        let work_id = work_page.entries[0].item.id.clone();
        assert_eq!(
            child_edges_of(&library, &work_id, WORK_ARTIFACT_RELATION)
                .await
                .len(),
            1
        );
        let member_ext = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::Shared,
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "work:42".into(),
            },
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "media:42".into(),
            },
        )
        .external_id()
        .unwrap();
        assert_eq!(
            catalog
                .lookup(Some(ARTIFACT_TYPE.into()), member_ext, String::new(), 8)
                .await
                .unwrap()
                .entries
                .len(),
            1
        );
        owner.close().await.unwrap();
    }

    // Ambiguous pre-existing target DB MUST fail closed instead of silently choosing the first match.
    let amb_target = dir.path().join("ambiguous-target.sqlite");
    let amb_url = importer::sqlite_rwc_url(&amb_target).unwrap();
    weft_storage::Store::migrate(&amb_url).await.unwrap();
    {
        let owner = Owner::open_existing(&amb_url).await.unwrap();
        let library = Library::local(owner.clone(), "amb-space");
        library.catalog().initialize().await.unwrap();
        let dup_ext = ExternalId {
            namespace: "trove.alpha".into(),
            value: "work:42".into(),
        };
        let m1 = record_mutation(
            "dup-1".into(),
            trove_core::library::catalog::Record {
                type_id: WORK_TYPE.into(),
                title: "Duplicate 1".into(),
                external_id: Some(dup_ext.clone()),
                properties: Default::default(),
            },
        )
        .unwrap();
        let m2 = record_mutation(
            "dup-2".into(),
            trove_core::library::catalog::Record {
                type_id: WORK_TYPE.into(),
                title: "Duplicate 2".into(),
                external_id: Some(dup_ext),
                properties: Default::default(),
            },
        )
        .unwrap();
        library
            .apply("inject-ambiguous-works".into(), None, vec![m1, m2])
            .await
            .unwrap();
        owner.close().await.unwrap();
    }
    let amb_err = importer::run(ImportArgs {
        bundle,
        target: TargetArgs {
            target_sqlite: Some(amb_target),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("amb-space".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap_err();
    assert!(
        amb_err.to_string().contains("ambiguous existing catalog"),
        "expected fail-closed ambiguous lookup error, got: {amb_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_and_resumed_runs_produce_identical_edge_counts_with_explicit_has_artifact() {
    use trove_core::library::catalog::{
        AUTHORED_RELATION, ExternalId, WORK_ARTIFACT_RELATION, WORK_TYPE,
    };

    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("explicit-has-artifact.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'creator:1', 'Creator 1')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'work:1', 'Work 1')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_role) VALUES \
         (1, 1, 'provider-a', 'trove.provider-a', 'media:1', 'clip.mp4', 'video', 'primary')",
    ))
    .await
    .unwrap();
    // Explicit `trove:has_artifact` row matching the Artifact phase link!
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:has_artifact', 'works', 1, 'artifacts', 1, NULL), \
         (2, 'trove:authored_by', 'works', 1, 'authors', 1, 'creator')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    // Fresh run on empty target A.
    let target_fresh = dir.path().join("fresh-target.sqlite");
    let r_fresh = importer::run(ImportArgs {
        bundle: bundle.clone(),
        target: TargetArgs {
            target_sqlite: Some(target_fresh.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("edge-parity".into()),
        profile_name: None,
        state_db: Some(dir.path().join("fresh-state.sqlite")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(
        r_fresh.counts.edges, 1,
        "explicit has_artifact row must reuse the Artifact-phase edge on a fresh run"
    );

    // Interrupted + resumed run on target B: run once, clear `imported_edges` in sidecar, resume!
    let target_resumed = dir.path().join("resumed-target.sqlite");
    let state_resumed = dir.path().join("resumed-state.sqlite");
    importer::run(ImportArgs {
        bundle: bundle.clone(),
        target: TargetArgs {
            target_sqlite: Some(target_resumed.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("edge-parity".into()),
        profile_name: None,
        state_db: Some(state_resumed.clone()),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    {
        let conn = rusqlite::Connection::open(&state_resumed).unwrap();
        conn.execute("DELETE FROM edge_map", []).unwrap();
    }
    let r_resumed = importer::run(ImportArgs {
        bundle,
        target: TargetArgs {
            target_sqlite: Some(target_resumed.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 2,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("edge-parity".into()),
        profile_name: None,
        state_db: Some(state_resumed),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(r_resumed.counts.edges, 0);

    let count_edges = |sqlite_path: PathBuf| async move {
        let owner = Owner::open_existing(&importer::sqlite_rwc_url(&sqlite_path).unwrap())
            .await
            .unwrap();
        let library = Library::local(owner.clone(), "edge-parity");
        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.provider-a".into(),
                    value: "work:1".into(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let has_art = child_edges_of(&library, &work_id, WORK_ARTIFACT_RELATION)
            .await
            .len();
        let mut authored = 0usize;
        for item in all_catalog_items(&library).await {
            authored += child_edges_of(&library, &item.summary.id, AUTHORED_RELATION)
                .await
                .len();
        }
        owner.close().await.unwrap();
        (has_art, authored)
    };
    assert_eq!(count_edges(target_fresh).await, (1, 1));
    assert_eq!(count_edges(target_resumed).await, (1, 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_bundle_rejects_uncheckpointed_wal_and_hashes_exact_imported_snapshot() {
    use sha2::{Digest, Sha256};

    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("wal-bundle.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'work:1', 'Base Work')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    // Open in WAL mode with autocheckpoint disabled and commit Work 2 strictly into `-wal`.
    let writer = rusqlite::Connection::open(&bundle).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer
        .pragma_update(None, "wal_autocheckpoint", 0_i64)
        .unwrap();
    writer
        .execute(
            "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
             (2, 'provider-a', 'trove.provider-a', 'work:2', 'WAL-Only Work')",
            [],
        )
        .unwrap();
    let wal_path = PathBuf::from(format!("{}-wal", bundle.display()));
    assert!(
        wal_path.exists() && std::fs::metadata(&wal_path).unwrap().len() > 0,
        "expected active uncheckpointed -wal sidecar"
    );

    // Unsealed WAL bundle MUST fail closed BEFORE touching target SQLite.
    let target = dir.path().join("wal-target.sqlite");
    let state = dir.path().join("wal-state.sqlite");
    let err = importer::run(ImportArgs {
        bundle: bundle.clone(),
        target: TargetArgs {
            target_sqlite: Some(target.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("wal-space".into()),
        profile_name: None,
        state_db: Some(state.clone()),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("unsealed"),
        "expected unsealed WAL rejection, got: {err}"
    );
    assert!(
        !target.exists(),
        "unsealed bundle check must fail before creating target SQLite"
    );

    // Checkpoint and seal the bundle (`journal_mode=DELETE`), closing the writer cleanly.
    writer
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;")
        .unwrap();
    drop(writer);
    assert!(!wal_path.exists());

    // Now the sealed snapshot imports BOTH Work 1 and Work 2, and sidecar `bundle_sha256`
    // matches the exact sealed bytes read from disk.
    let expected_bytes = std::fs::read(&bundle).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(&expected_bytes);
    let expected_sha256: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();

    let report = importer::run(ImportArgs {
        bundle,
        target: TargetArgs {
            target_sqlite: Some(target),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("wal-space".into()),
        profile_name: None,
        state_db: Some(state.clone()),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.works, 2);

    let state_conn = rusqlite::Connection::open(&state).unwrap();
    let recorded_sha: String = state_conn
        .query_row(
            "SELECT v FROM import_meta WHERE k = 'bundle_sha256'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recorded_sha, expected_sha256);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creator_identity_canonicalization_merges_with_live_publish_and_enforces_strict_mode() {
    use trove_core::library::catalog::{
        ExternalId, PUBLIC_IDENTITY_TYPE,
        facts::ALIASES_PROPERTY,
        projection::{PublicationMetadata, PublishedFile},
    };

    let dir = tempfile::tempdir().unwrap();
    let (h1, s1) = write_cas_blob(&dir.path().join("cas"), b"creator-canon-video-bytes");
    let alice_canonical = "creator:01950000-0000-7000-8000-000000000001";
    let bob_canonical = "creator:01950000-0000-7000-8000-000000000002";

    let aliases_path = dir.path().join("creator_aliases.json");
    std::fs::write(
        &aliases_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "provider-a": {
                "creator:username:alice_handle": alice_canonical
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let bundle = dir.path().join("creator-canon.sqlite3");
    let db = Database::connect(importer::sqlite_rwc_url(&bundle).unwrap())
        .await
        .unwrap();
    create_vnext_bundle_schema(&db).await.unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, canonical_external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'creator:username:alice_handle', NULL, 'Alice'), \
         (2, 'provider-a', 'trove.provider-a', 'creator:username:bob_handle', ?, 'Bob'), \
         (3, 'provider-a', 'trove.provider-a', 'creator:username:carol_unmapped', NULL, 'Carol')",
        vec![bob_canonical.into()],
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'trove.provider-a', 'work:alice-1', 'Alice Work')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored_by', 'works', 1, 'authors', 1, 'creator')",
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    // 1. Strict `--require-canonical-creators` fails closed before writing any catalog items.
    let strict_target = dir.path().join("strict-creators.sqlite");
    let strict_err = importer::run(ImportArgs {
        bundle: bundle.clone(),
        target: TargetArgs {
            target_sqlite: Some(strict_target.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("strict-creators".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: Some(aliases_path.clone()),
        require_canonical_creators: true,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap_err();
    assert!(
        strict_err.to_string().contains("carol_unmapped"),
        "expected unmapped creator diagnostic, got: {strict_err}"
    );
    let strict_owner = Owner::open_existing(&importer::sqlite_rwc_url(&strict_target).unwrap())
        .await
        .unwrap();
    let strict_lib = Library::local(strict_owner.clone(), "strict-creators");
    assert!(all_catalog_items(&strict_lib).await.is_empty());
    strict_owner.close().await.unwrap();

    // 2. Non-strict mode imports canonicalized creators, reports unmapped creators, and merges
    // cleanly with subsequent live `Catalog::project_metadata` using canonical UUID.
    let target = dir.path().join("canon-creators.sqlite");
    let report = importer::run(ImportArgs {
        bundle: bundle.clone(),
        target: TargetArgs {
            target_sqlite: Some(target.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("canon-creators".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: Some(aliases_path.clone()),
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.counts.canonicalized_creators, 2);
    assert_eq!(report.counts.unmapped_username_creators, 1);
    assert_eq!(report.unmapped_creators.len(), 1);
    assert_eq!(
        report.unmapped_creators[0].external_val,
        "creator:username:carol_unmapped"
    );

    let owner = Owner::open_existing(&importer::sqlite_rwc_url(&target).unwrap())
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "canon-creators");
    let catalog = library.catalog();
    let alice_ext = ExternalId {
        namespace: "trove.provider-a".into(),
        value: alice_canonical.into(),
    };
    let bob_ext = ExternalId {
        namespace: "trove.provider-a".into(),
        value: bob_canonical.into(),
    };
    let alice_page = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            alice_ext.clone(),
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(alice_page.entries.len(), 1);
    let alice_id = alice_page.entries[0].item.id.clone();
    let alice_item = library.get(alice_id.clone()).await.unwrap();
    let alice_aliases: Vec<&str> = alice_item.properties[ALIASES_PROPERTY]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(alice_aliases.contains(&"alice_handle"));

    let bob_item = library
        .get(
            catalog
                .lookup(Some(PUBLIC_IDENTITY_TYPE.into()), bob_ext, String::new(), 4)
                .await
                .unwrap()
                .entries[0]
                .item
                .id
                .clone(),
        )
        .await
        .unwrap();
    let bob_aliases: Vec<&str> = bob_item.properties[ALIASES_PROPERTY]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(bob_aliases.contains(&"bob_handle"));

    // Live publish with canonical `creator:0195...` merges into the exact SAME Author item!
    let (live_file_id, live_file) = publish_raw_file_item(
        &library,
        "live-canon-alice",
        "alice.mp4",
        &h1,
        s1,
        "video/mp4",
    )
    .await;
    let live_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&serde_json::json!({
            "authors": [{"external_id": {"namespace": "trove.provider-a", "value": alice_canonical}, "title": "Alice", "role": "creator"}],
            "work": {"external_id": {"namespace": "trove.provider-a", "value": "work:alice-live"}, "title": "Alice Live Work"},
            "media": {
                "external_id": {"namespace": "trove.provider-a", "value": "media:alice-live"},
                "name": "alice.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.provider-a",
            PublishedFile {
                item_id: &live_file_id,
                file: Some(&live_file),
                ..PublishedFile::default()
            },
            &live_meta,
        )
        .await
        .unwrap();
    let alice_after_live = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            alice_ext.clone(),
            String::new(),
            8,
        )
        .await
        .unwrap();
    assert_eq!(alice_after_live.entries.len(), 1);
    assert_eq!(alice_after_live.entries[0].item.id, alice_id);
    owner.close().await.unwrap();

    // 3. Reverse order: live publish creates canonical `creator:0195...` FIRST, then historical
    // `native_import` merges `creator:username:alice_handle` into it AND syncs `"alice_handle"` alias!
    let rev_target = dir.path().join("reverse-canon.sqlite");
    let rev_url = importer::sqlite_rwc_url(&rev_target).unwrap();
    weft_storage::Store::migrate(&rev_url).await.unwrap();
    let live_alice_id = {
        let owner = Owner::open_existing(&rev_url).await.unwrap();
        let library = Library::local(owner.clone(), "rev-canon");
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();
        let (fid, fobj) = publish_raw_file_item(
            &library,
            "rev-live-alice",
            "alice.mp4",
            &h1,
            s1,
            "video/mp4",
        )
        .await;
        catalog
            .project_metadata(
                "trove.provider-a",
                PublishedFile {
                    item_id: &fid,
                    file: Some(&fobj),
                    ..PublishedFile::default()
                },
                &live_meta,
            )
            .await
            .unwrap();
        let id = catalog
            .lookup(
                Some(PUBLIC_IDENTITY_TYPE.into()),
                alice_ext.clone(),
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        owner.close().await.unwrap();
        id
    };
    importer::run(ImportArgs {
        bundle,
        target: TargetArgs {
            target_sqlite: Some(rev_target.clone()),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 4,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("rev-canon".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: Some(aliases_path),
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    let owner = Owner::open_existing(&rev_url).await.unwrap();
    let library = Library::local(owner.clone(), "rev-canon");
    let merged_page = library
        .catalog()
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            alice_ext,
            String::new(),
            8,
        )
        .await
        .unwrap();
    assert_eq!(merged_page.entries.len(), 1);
    assert_eq!(merged_page.entries[0].item.id, live_alice_id);
    let merged_item = library.get(live_alice_id).await.unwrap();
    let merged_aliases: Vec<&str> = merged_item.properties[ALIASES_PROPERTY]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        merged_aliases.contains(&"alice_handle"),
        "historical handle alias must be preserved onto pre-existing live Author: {merged_aliases:?}"
    );
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_pins_import_funnel_accounting_idempotency_and_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let bundle_path = dir.path().join("vp-funnel.sqlite3");
    let cas_source = dir.path().join("cas-source");
    let cas_target = dir.path().join("cas-target");
    std::fs::create_dir_all(&cas_source).unwrap();

    let bytes_a = b"account-a-verified-media-payload-0001".to_vec();
    let bytes_b = b"account-b-verified-media-payload-0002".to_vec();
    let bytes_missing = b"not-present-in-cas-payload-0003".to_vec();
    let (hash_a, _) = write_cas_blob(&cas_source, &bytes_a);
    let (hash_b, _) = write_cas_blob(&cas_source, &bytes_b);
    let hash_missing = blake3::hash(&bytes_missing).to_hex().to_string();
    let hash_wrong = blake3::hash(b"stale-conflicting-hash-payload")
        .to_hex()
        .to_string();

    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_bundle_schema(&db).await.unwrap();

    // Two distinct accounts (acct-a, acct-b) sharing the SAME provider & media external_val.
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'provider-a:acct-a', 'creator-a', 'Creator A'), \
         (2, 'provider-a', 'provider-a:acct-b', 'creator-b', 'Creator B')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, published_ms) VALUES \
         (1, 'provider-a', 'provider-a:acct-a', 'work-1', 'Work A1', 1796270400000), \
         (2, 'provider-a', 'provider-a:acct-b', 'work-1', 'Work B1', 1796270400000), \
         (3, 'provider-a', 'provider-a:acct-a', 'work-2', 'Work A Missing CAS', 1796270400000)",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored', 'authors', 1, 'works', 1, 'creator'), \
         (2, 'trove:authored', 'authors', 2, 'works', 2, 'creator'), \
         (3, 'trove:authored', 'authors', 1, 'works', 3, 'creator')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_mime, original_name, first_import_ms, latest_import_ms) VALUES \
         (1, 1, 'provider-a', 'provider-a:acct-a', 'shared-media-1', 'a1.mp4', 'video', 'video/mp4', 'a1.mp4', 1796270400000, 1796270400000), \
         (2, 2, 'provider-a', 'provider-a:acct-b', 'shared-media-1', 'b1.mp4', 'video', 'video/mp4', 'b1.mp4', 1796270400000, 1796270400000), \
         (3, 3, 'provider-a', 'provider-a:acct-a', 'missing-cas-media', 'm1.mp4', 'video', 'video/mp4', 'm1.mp4', 1796270400000, 1796270400000)",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', ?, ?), \
         (2, 2, 'original', 1, 'primary', ?, ?), \
         (3, 3, 'original', 1, 'primary', ?, ?)",
        vec![
            (bytes_a.len() as i64).into(),
            hash_a.clone().into(),
            (bytes_b.len() as i64).into(),
            hash_b.clone().into(),
            (bytes_missing.len() as i64).into(),
            hash_missing.clone().into(),
        ],
    ))
    .await
    .unwrap();

    // Add optional `source_id` column and insert 9 `ingest_ledger` rows exercising every funnel bucket:
    //  1. Ready + inserted under Account A's explicit subscription UUID
    //  2. Ready + inserted under Account B's explicit subscription UUID (isolated scope despite same external_val & target_key)
    //  3. Empty version_pin -> input only (not pinned)
    //  4. Unknown external_val -> pinned only (not mappable)
    //  5. Missing CAS blob -> mappable only (not ready, never inserted)
    //  6. Wrong hash against Account A's Ready File -> mappable + ready + conflict
    //  7. Distinct target_key aliasing Account A's already-bound File -> mappable + ready + conflict
    //  8. Exact duplicate of row 1 -> mappable + ready + already_present
    //  9. Valid Ready file + creator author, but NO `source_id`/`subscription_id` AND NO matching
    //     `trove:subscription` item in target DB -> MUST be unmappable (NEVER falls back to creator UUID!)
    let sub_a_uuid = uuid::Uuid::now_v7().to_string();
    let sub_b_uuid = uuid::Uuid::now_v7().to_string();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "ALTER TABLE ingest_ledger ADD COLUMN source_id TEXT",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO ingest_ledger (id, provider_id, account_scope, target_key, version_pin, blake3_hex, size_bytes, external_ns, external_val, source_id) VALUES \
         (1, 'provider-a', 'acct-a', 'media:clip-1', 'pin-a-v1', ?, ?, 'provider-a:acct-a', 'shared-media-1', ?), \
         (2, 'provider-a', 'acct-b', 'media:clip-1', 'pin-b-v1', ?, ?, 'provider-a:acct-b', 'shared-media-1', ?), \
         (3, 'provider-a', 'acct-a', 'media:unpinned', '', ?, ?, 'provider-a:acct-a', 'shared-media-1', ?), \
         (4, 'provider-a', 'acct-a', 'media:orphan', 'pin-orphan', ?, ?, 'provider-a:acct-a', 'nonexistent-media', ?), \
         (5, 'provider-a', 'acct-a', 'media:nocas', 'pin-nocas', ?, ?, 'provider-a:acct-a', 'missing-cas-media', ?), \
         (6, 'provider-a', 'acct-a', 'media:clip-1', 'pin-a-v1', ?, ?, 'provider-a:acct-a', 'shared-media-1', ?), \
         (7, 'provider-a', 'acct-a', 'media:clip-1-alias', 'pin-a-alias', ?, ?, 'provider-a:acct-a', 'shared-media-1', ?), \
         (8, 'provider-a', 'acct-a', 'media:clip-1', 'pin-a-v1', ?, ?, 'provider-a:acct-a', 'shared-media-1', ?), \
         (9, 'provider-a', 'acct-a', 'media:creator-only-no-sub', 'pin-no-sub', ?, ?, 'provider-a:acct-a', 'shared-media-1', NULL)",
        vec![
            hash_a.clone().into(),
            (bytes_a.len() as i64).into(),
            sub_a_uuid.clone().into(),
            hash_b.clone().into(),
            (bytes_b.len() as i64).into(),
            sub_b_uuid.into(),
            hash_a.clone().into(),
            (bytes_a.len() as i64).into(),
            sub_a_uuid.clone().into(),
            hash_a.clone().into(),
            (bytes_a.len() as i64).into(),
            sub_a_uuid.clone().into(),
            hash_missing.into(),
            (bytes_missing.len() as i64).into(),
            sub_a_uuid.clone().into(),
            hash_wrong.into(),
            (bytes_a.len() as i64).into(),
            sub_a_uuid.clone().into(),
            hash_a.clone().into(),
            (bytes_a.len() as i64).into(),
            sub_a_uuid.clone().into(),
            hash_a.clone().into(),
            (bytes_a.len() as i64).into(),
            sub_a_uuid.into(),
            hash_a.into(),
            (bytes_a.len() as i64).into(),
        ],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    // Run 1: Without `--cas-target-root` -> NEVER registers unverified pins!
    let nocas_db = dir.path().join("target-nocas.sqlite");
    let report_nocas = importer::run(ImportArgs {
        bundle: bundle_path.clone(),
        target: TargetArgs {
            target_sqlite: Some(nocas_db),
            target_postgres: None,
        },
        cas_target_root: None,
        cas_source_roots: Vec::new(),
        register_ready: false,
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("vp-funnel-nocas".into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report_nocas.version_pin_input, 9);
    assert_eq!(report_nocas.version_pin_pinned, 8);
    assert_eq!(report_nocas.version_pin_mappable, 6);
    assert_eq!(report_nocas.version_pin_ready, 0);
    assert_eq!(report_nocas.version_pin_inserted, 0);
    assert_eq!(report_nocas.version_pin_already_present, 0);
    assert_eq!(report_nocas.version_pin_conflicts, 0);

    // Run 2: With `--cas-target-root` + `--register-ready` -> exact funnel accounting.
    let target_db = dir.path().join("target-ready.sqlite");
    let state_db = dir.path().join("state-ready.sqlite");
    let report = importer::run(ImportArgs {
        bundle: bundle_path.clone(),
        target: TargetArgs {
            target_sqlite: Some(target_db.clone()),
            target_postgres: None,
        },
        cas_target_root: Some(cas_target.clone()),
        cas_source_roots: vec![cas_source.clone()],
        register_ready: true,
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("vp-funnel-ready".into()),
        profile_name: None,
        state_db: Some(state_db.clone()),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(report.version_pin_input, 9);
    assert_eq!(report.version_pin_pinned, 8);
    assert_eq!(report.version_pin_mappable, 6);
    assert_eq!(report.version_pin_ready, 5);
    assert_eq!(report.version_pin_inserted, 2);
    assert_eq!(report.version_pin_already_present, 1);
    assert_eq!(report.version_pin_conflicts, 2);

    // Run 3: Idempotent re-run on same DB -> 0 new inserts, 3 already_present, 2 conflicts.
    let replay = importer::run(ImportArgs {
        bundle: bundle_path,
        target: TargetArgs {
            target_sqlite: Some(target_db),
            target_postgres: None,
        },
        cas_target_root: Some(cas_target),
        cas_source_roots: vec![cas_source],
        register_ready: true,
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some("vp-funnel-ready".into()),
        profile_name: None,
        state_db: Some(state_db),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(replay.version_pin_input, 9);
    assert_eq!(replay.version_pin_pinned, 8);
    assert_eq!(replay.version_pin_mappable, 6);
    assert_eq!(replay.version_pin_ready, 5);
    assert_eq!(replay.version_pin_inserted, 0);
    assert_eq!(replay.version_pin_already_present, 3);
    assert_eq!(replay.version_pin_conflicts, 2);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_pins_e2e_real_ingest_subscription_all_four_scenarios() {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use trove_core::library::{
        ItemFilter, ItemQuery,
        catalog::{
            ExternalId, FILE_TYPE, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters,
            SubscriptionKind, SubscriptionRoute,
        },
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_ingest::{
        Config as IngestConfig, IncrementalDiscovery, IngestRuntime, JobKey, JobState, SubmitJob,
        jobs::PublicationEffect,
    };
    use weft_plugin_host::{Endpoint, Host, Registration};
    use weft_plugin_sdk::{
        Call, CancellationToken, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream,
        Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Server, Target,
    };
    use weft_storage::{
        Store,
        items::{ItemSpaceKey, LocalFileFact, LocalFileStatus},
    };

    #[derive(Clone)]
    struct MockTargetNode {
        target: Target,
        children: Vec<String>,
        payload: Vec<u8>,
    }

    #[derive(Default)]
    struct MockProviderState {
        nodes: BTreeMap<String, MockTargetNode>,
    }

    struct CountingMockPlugin {
        state: Arc<Mutex<MockProviderState>>,
        describe_calls: Arc<AtomicUsize>,
        discover_calls: Arc<AtomicUsize>,
        read_calls: Arc<AtomicUsize>,
    }

    impl Plugin for CountingMockPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: "trove.provider-a".into(),
                artifact: "v1".into(),
                capabilities: vec!["discover".into(), "read".into()],
                incremental_discovery: true,
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            let (entry, targets) = if request.describe_only {
                self.describe_calls.fetch_add(1, Ordering::SeqCst);
                let state = self.state.lock().unwrap();
                let entry = state
                    .nodes
                    .get(&request.target)
                    .map(|n| n.target.clone())
                    .ok_or_else(|| ConnectError::not_found("target not found"))?;
                (entry, Vec::new())
            } else {
                self.discover_calls.fetch_add(1, Ordering::SeqCst);
                let state = self.state.lock().unwrap();
                let node = state
                    .nodes
                    .get(&request.target)
                    .ok_or_else(|| ConnectError::not_found("root not found"))?;
                let children = if node.target.directory {
                    node.children
                        .iter()
                        .map(|id| state.nodes[id].target.clone())
                        .collect()
                } else {
                    Vec::new()
                };
                (node.target.clone(), children)
            };
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(entry).into(),
                targets,
                r#final: true,
                sequence: 1,
                ..Default::default()
            };
            Ok(Box::pin(futures::stream::iter(vec![Ok(frame)])))
        }

        async fn read(
            &self,
            call: Call,
            request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            let payload = {
                let state = self.state.lock().unwrap();
                state
                    .nodes
                    .get(&request.target.id)
                    .map(|n| n.payload.clone())
                    .ok_or_else(|| ConnectError::not_found("file not found"))?
            };
            let offset = request.offset as usize;
            let end = request
                .length
                .map(|len| (offset + len as usize).min(payload.len()))
                .unwrap_or(payload.len());
            let slice = payload[offset..end].to_vec();
            let mut frames = Vec::new();
            let mut seq = 1;
            if !slice.is_empty() {
                frames.push(Ok(ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: seq,
                    offset: request.offset,
                    data: slice.clone(),
                    ..Default::default()
                }));
                seq += 1;
            }
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: seq,
                offset: request.offset + slice.len() as u64,
                complete: true,
                ..Default::default()
            }));
            Ok(Box::pin(futures::stream::iter(frames)))
        }
    }

    fn dir_target(id: &str, name: &str, version: &str) -> Target {
        Target {
            id: id.into(),
            display_name: name.into(),
            version: version.into(),
            directory: true,
            ..Default::default()
        }
    }

    fn file_target(id: &str, name: &str, version: &str, size: u64) -> Target {
        Target {
            id: id.into(),
            display_name: name.into(),
            version: version.into(),
            directory: false,
            size: Some(size),
            public_metadata: br#"{"media":"sample"}"#.to_vec(),
            ..Default::default()
        }
    }

    // Use `/tmp` so Unix socket path length always stays well under macOS SUN_LEN (104 bytes).
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let bundle_path = dir.path().join("vp-e2e.sqlite3");
    let target_db = dir.path().join("target.sqlite");
    let cas_source = dir.path().join("cas-source");
    let cas_target = dir.path().join("cas-target");
    std::fs::create_dir_all(&cas_source).unwrap();

    let clip1_v1 = b"historical-cas-verified-clip-1-v1-bytes".to_vec();
    let clip1_v2 = b"updated-remote-clip-1-v2-bytes-downloaded".to_vec();
    let clip_unready_bytes = b"clip-whose-ready-fact-will-be-cleared".to_vec();
    let clip_nocas_bytes = b"clip-missing-from-cas-at-import-time".to_vec();

    let (clip1_v1_hash, _) = write_cas_blob(&cas_source, &clip1_v1);
    let (clip_unready_hash, _) = write_cas_blob(&cas_source, &clip_unready_bytes);
    let clip_nocas_hash = blake3::hash(&clip_nocas_bytes).to_hex().to_string();

    let db = Database::connect(importer::sqlite_rwc_url(&bundle_path).unwrap())
        .await
        .unwrap();
    create_bundle_schema(&db).await.unwrap();

    // Seed Account A (creator-a) with 3 works/artifacts/files and Account B (creator-b) with 0 pins.
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'provider-a:acct-a', 'creator-a', 'Creator A'), \
         (2, 'provider-a', 'provider-a:acct-b', 'creator-b', 'Creator B')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, published_ms) VALUES \
         (1, 'provider-a', 'provider-a:acct-a', 'w-clip1', 'Clip 1', 1796270400000), \
         (2, 'provider-a', 'provider-a:acct-a', 'w-unready', 'Clip Unready', 1796270400000), \
         (3, 'provider-a', 'provider-a:acct-a', 'w-nocas', 'Clip No CAS', 1796270400000)",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored', 'authors', 1, 'works', 1, 'creator'), \
         (2, 'trove:authored', 'authors', 1, 'works', 2, 'creator'), \
         (3, 'trove:authored', 'authors', 1, 'works', 3, 'creator')",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_mime, original_name, first_import_ms, latest_import_ms) VALUES \
         (1, 1, 'provider-a', 'provider-a:acct-a', 'art-clip1', 'clip1.mp4', 'video', 'video/mp4', 'clip1.mp4', 1796270400000, 1796270400000), \
         (2, 2, 'provider-a', 'provider-a:acct-a', 'art-unready', 'unready.mp4', 'video', 'video/mp4', 'unready.mp4', 1796270400000, 1796270400000), \
         (3, 3, 'provider-a', 'provider-a:acct-a', 'art-nocas', 'nocas.mp4', 'video', 'video/mp4', 'nocas.mp4', 1796270400000, 1796270400000)",
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', ?, ?), \
         (2, 2, 'original', 1, 'primary', ?, ?), \
         (3, 3, 'original', 1, 'primary', ?, ?)",
        vec![
            (clip1_v1.len() as i64).into(),
            clip1_v1_hash.clone().into(),
            (clip_unready_bytes.len() as i64).into(),
            clip_unready_hash.clone().into(),
            (clip_nocas_bytes.len() as i64).into(),
            clip_nocas_hash.clone().into(),
        ],
    ))
    .await
    .unwrap();
    db.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO ingest_ledger (id, provider_id, account_scope, target_key, version_pin, blake3_hex, size_bytes, external_ns, external_val) VALUES \
         (1, 'provider-a', 'acct-a', 'media:clip-1', 'pin-v1', ?, ?, 'provider-a:acct-a', 'art-clip1'), \
         (2, 'provider-a', 'acct-a', 'media:clip-unready', 'pin-u1', ?, ?, 'provider-a:acct-a', 'art-unready'), \
         (3, 'provider-a', 'acct-a', 'media:clip-nocas', 'pin-nocas', ?, ?, 'provider-a:acct-a', 'art-nocas')",
        vec![
            clip1_v1_hash.clone().into(),
            (clip1_v1.len() as i64).into(),
            clip_unready_hash.clone().into(),
            (clip_unready_bytes.len() as i64).into(),
            clip_nocas_hash.clone().into(),
            (clip_nocas_bytes.len() as i64).into(),
        ],
    ))
    .await
    .unwrap();
    db.close().await.unwrap();

    // Regression (a): With ONLY creator items (NO `trove:subscription` item in target DB and NO
    // `source_id`/`subscription_id` column in bundle), `native_import` MUST NOT fall back to the
    // creator UUID as `source_id`! All 3 rows must be counted unmappable (`inserted == 0`).
    let space_name = "vp-e2e";
    let unsub_report = importer::run(ImportArgs {
        bundle: bundle_path.clone(),
        target: TargetArgs {
            target_sqlite: Some(target_db.clone()),
            target_postgres: None,
        },
        cas_target_root: Some(cas_target.clone()),
        cas_source_roots: vec![cas_source.clone()],
        register_ready: true,
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some(space_name.into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(unsub_report.version_pin_input, 3);
    assert_eq!(unsub_report.version_pin_pinned, 3);
    assert_eq!(
        unsub_report.version_pin_mappable, 0,
        "rows lacking explicit source_id and matching trove:subscription must NEVER fall back to creator UUID"
    );
    assert_eq!(unsub_report.version_pin_ready, 0);
    assert_eq!(unsub_report.version_pin_inserted, 0);

    // Regression (b): Create real `trove:subscription` Catalog items in the target DB:
    //  - `sub_a_coll` (`Collection` subscription matching `(trove.provider-a, media:clip-1)` under `acct-a`)
    //  - `sub_b_coll` (`Collection` subscription matching `(trove.provider-a, media:clip-1)` under `acct-b`)
    // Note `sub_a_coll.item_id` is a dedicated subscription UUID (NOT a creator UUID!).
    let target_url = importer::sqlite_rwc_url(&target_db).unwrap();
    let (sub_a_uuid, sub_b_uuid, file_clip1_uuid, file_unready_uuid) = {
        let owner = Owner::open_existing(&target_url).await.unwrap();
        let library = Library::local(owner.clone(), space_name);
        let catalog = library.catalog();
        let sub_a = catalog
            .ensure_subscription(
                "ensure-sub-a-coll".into(),
                SubscriptionDraft {
                    kind: SubscriptionKind::Collection,
                    title: "Account A Collection Sub".into(),
                    external_id: ExternalId {
                        namespace: "provider-a:acct-a".into(),
                        value: "media:clip-1".into(),
                    },
                    source_provider: "trove.provider-a".into(),
                    config: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: SubscriptionFilters::default(),
                        route_policy: SubscriptionRoute::Direct,
                        execution_node_id: "node-1".into(),
                        parent_item_id: None,
                        account_ref: None,
                        initial_window: None,
                    },
                },
            )
            .await
            .unwrap();
        let sub_b = catalog
            .ensure_subscription(
                "ensure-sub-b-coll".into(),
                SubscriptionDraft {
                    kind: SubscriptionKind::Collection,
                    title: "Account B Collection Sub".into(),
                    external_id: ExternalId {
                        namespace: "provider-a:acct-b".into(),
                        value: "media:clip-1".into(),
                    },
                    source_provider: "trove.provider-a".into(),
                    config: SubscriptionConfig {
                        enabled: true,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: SubscriptionFilters::default(),
                        route_policy: SubscriptionRoute::Direct,
                        execution_node_id: "node-1".into(),
                        parent_item_id: None,
                        account_ref: None,
                        initial_window: None,
                    },
                },
            )
            .await
            .unwrap();
        assert_ne!(sub_a.item_id, sub_b.item_id);

        let files_page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![FILE_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                32,
            )
            .await
            .unwrap();
        let file_clip1 = files_page
            .entries
            .iter()
            .find(|e| {
                e.item
                    .file
                    .as_ref()
                    .is_some_and(|f| f.hash == clip1_v1_hash)
            })
            .expect("clip1 File item")
            .item
            .id
            .clone();
        let file_unready = files_page
            .entries
            .iter()
            .find(|e| {
                e.item
                    .file
                    .as_ref()
                    .is_some_and(|f| f.hash == clip_unready_hash)
            })
            .expect("unready File item")
            .item
            .id
            .clone();
        owner.close().await.unwrap();
        (sub_a.item_id, sub_b.item_id, file_clip1, file_unready)
    };

    // Build a second sealed bundle exercising BOTH authoritative binding paths under `sub_a_uuid`:
    //  - Row 1 (`media:clip-1`): NO explicit `source_id`/`subscription_id` -> resolved authoritatively
    //    from the live `trove:subscription` Catalog item matching `(trove.provider-a, media:clip-1)`!
    //  - Row 2 (`media:clip-unready`): explicit `subscription_id = sub_a_uuid`.
    //  - Row 3 (`media:clip-nocas`): explicit `source_id = sub_a_uuid`.
    let bundle_bound = dir.path().join("vp-e2e-bound.sqlite3");
    let db2 = Database::connect(importer::sqlite_rwc_url(&bundle_bound).unwrap())
        .await
        .unwrap();
    create_bundle_schema(&db2).await.unwrap();
    db2.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "ALTER TABLE ingest_ledger ADD COLUMN source_id TEXT",
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "ALTER TABLE ingest_ledger ADD COLUMN subscription_id TEXT",
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO authors (id, source_provider, external_ns, external_val, title) VALUES \
         (1, 'provider-a', 'provider-a:acct-a', 'creator-a', 'Creator A'), \
         (2, 'provider-a', 'provider-a:acct-b', 'creator-b', 'Creator B')",
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO works (id, source_provider, external_ns, external_val, title, published_ms) VALUES \
         (1, 'provider-a', 'provider-a:acct-a', 'w-clip1', 'Clip 1', 1796270400000), \
         (2, 'provider-a', 'provider-a:acct-a', 'w-unready', 'Clip Unready', 1796270400000), \
         (3, 'provider-a', 'provider-a:acct-a', 'w-nocas', 'Clip No CAS', 1796270400000)",
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO edges (id, relation, from_table, from_id, to_table, to_id, role) VALUES \
         (1, 'trove:authored', 'authors', 1, 'works', 1, 'creator'), \
         (2, 'trove:authored', 'authors', 1, 'works', 2, 'creator'), \
         (3, 'trove:authored', 'authors', 1, 'works', 3, 'creator')",
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_string(
        DbBackend::Sqlite,
        "INSERT INTO artifacts (id, work_id, source_provider, external_ns, external_val, title, media_kind, media_mime, original_name, first_import_ms, latest_import_ms) VALUES \
         (1, 1, 'provider-a', 'provider-a:acct-a', 'art-clip1', 'clip1.mp4', 'video', 'video/mp4', 'clip1.mp4', 1796270400000, 1796270400000), \
         (2, 2, 'provider-a', 'provider-a:acct-a', 'art-unready', 'unready.mp4', 'video', 'video/mp4', 'unready.mp4', 1796270400000, 1796270400000), \
         (3, 3, 'provider-a', 'provider-a:acct-a', 'art-nocas', 'nocas.mp4', 'video', 'video/mp4', 'nocas.mp4', 1796270400000, 1796270400000)",
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO files (id, artifact_id, variant_key, is_preferred, media_role, size_bytes, blake3_hex) VALUES \
         (1, 1, 'original', 1, 'primary', ?, ?), \
         (2, 2, 'original', 1, 'primary', ?, ?), \
         (3, 3, 'original', 1, 'primary', ?, ?)",
        vec![
            (clip1_v1.len() as i64).into(),
            clip1_v1_hash.clone().into(),
            (clip_unready_bytes.len() as i64).into(),
            clip_unready_hash.clone().into(),
            (clip_nocas_bytes.len() as i64).into(),
            clip_nocas_hash.clone().into(),
        ],
    ))
    .await
    .unwrap();
    db2.execute_raw(Statement::from_sql_and_values(
        DbBackend::Sqlite,
        "INSERT INTO ingest_ledger (id, provider_id, account_scope, target_key, version_pin, blake3_hex, size_bytes, external_ns, external_val, source_id, subscription_id) VALUES \
         (1, 'provider-a', 'acct-a', 'media:clip-1', 'pin-v1', ?, ?, 'provider-a:acct-a', 'art-clip1', NULL, NULL), \
         (2, 'provider-a', 'acct-a', 'media:clip-unready', 'pin-u1', ?, ?, 'provider-a:acct-a', 'art-unready', NULL, ?), \
         (3, 'provider-a', 'acct-a', 'media:clip-nocas', 'pin-nocas', ?, ?, 'provider-a:acct-a', 'art-nocas', ?, NULL)",
        vec![
            clip1_v1_hash.clone().into(),
            (clip1_v1.len() as i64).into(),
            clip_unready_hash.clone().into(),
            (clip_unready_bytes.len() as i64).into(),
            sub_a_uuid.clone().into(),
            clip_nocas_hash.into(),
            (clip_nocas_bytes.len() as i64).into(),
            sub_a_uuid.clone().into(),
        ],
    ))
    .await
    .unwrap();
    db2.close().await.unwrap();

    let import_report = importer::run(ImportArgs {
        bundle: bundle_bound,
        target: TargetArgs {
            target_sqlite: Some(target_db.clone()),
            target_postgres: None,
        },
        cas_target_root: Some(cas_target.clone()),
        cas_source_roots: vec![cas_source],
        register_ready: true,
        cas_jobs: None,
        batch_size: 16,
        checkpoint_every: 0,
        save_views: false,
        views_only: false,
        graph_only: false,
        adopt_only: false,
        space_id: Some(space_name.into()),
        profile_name: None,
        state_db: Some(PathBuf::from(":memory:")),
        creator_aliases: None,
        require_canonical_creators: false,
        skip_search_rebuild: true,
        json_report: None,
        progress_file: None,
    })
    .await
    .unwrap();
    assert_eq!(import_report.version_pin_input, 3);
    assert_eq!(import_report.version_pin_pinned, 3);
    assert_eq!(import_report.version_pin_mappable, 3);
    assert_eq!(import_report.version_pin_ready, 2);
    assert_eq!(import_report.version_pin_inserted, 2);
    assert_eq!(import_report.version_pin_already_present, 0);
    assert_eq!(import_report.version_pin_conflicts, 0);

    // Spin up a REAL `weft-ingest::IngestRuntime` + `FileStore` + mock `Plugin` over Unix socket.
    let store = Arc::new(Store::open_existing(&target_url).await.unwrap());
    let node_id = store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: space_name.into(),
    };
    let scope_a = super::version_pins::management_publication_scope(
        &sub_a_uuid,
        "trove.provider-a",
        space_name,
        &node_id,
    )
    .unwrap();
    let scope_b = super::version_pins::management_publication_scope(
        &sub_b_uuid,
        "trove.provider-a",
        space_name,
        &node_id,
    )
    .unwrap();
    assert_ne!(scope_a, scope_b);

    let cas = FileStore::open(&cas_target).unwrap();
    let managed_files = Arc::new(ManagedFiles::new(cas.clone()));
    let provider_state = Arc::new(Mutex::new(MockProviderState::default()));
    let describe_calls = Arc::new(AtomicUsize::new(0));
    let discover_calls = Arc::new(AtomicUsize::new(0));
    let read_calls = Arc::new(AtomicUsize::new(0));

    let sock_path = dir.path().join("mock-provider.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let server_stop = CancellationToken::new();
    let stop_clone = server_stop.clone();
    let plugin_impl = CountingMockPlugin {
        state: provider_state.clone(),
        describe_calls: describe_calls.clone(),
        discover_calls: discover_calls.clone(),
        read_calls: read_calls.clone(),
    };
    let server_task = tokio::spawn(async move {
        Server::new(plugin_impl)
            .unwrap()
            .serve(listener, stop_clone)
            .await
            .unwrap();
    });

    let wait = Duration::from_secs(15);
    let host = Host::new();
    let plugin_handle = host
        .register(Registration {
            plugin_id: "trove.provider-a".into(),
            artifact: "v1".into(),
            endpoint: Endpoint::DevelopmentSocket(sock_path),
            startup_timeout: wait,
            shutdown_timeout: wait,
        })
        .await
        .unwrap();
    let runtime = IngestRuntime::open(
        store.clone(),
        managed_files.clone(),
        dir.path().join("staging"),
        IngestConfig {
            lease_ms: 10_000,
            call_timeout: wait,
            max_staging_bytes: 16 * 1024 * 1024,
            provider_capacity: Default::default(),
        },
    )
    .await
    .unwrap();
    let jobs = runtime.jobs();

    let submit_job = |pub_scope: &str, root: &str| SubmitJob {
        key: JobKey {
            namespace: "trove".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: pub_scope.to_owned(),
        target_node: node_id.clone(),
        plugin_id: "trove.provider-a".into(),
        artifact: "v1".into(),
        space: space.clone(),
        parent_item_id: None,
        source: root.to_owned(),
        incremental: Some(IncrementalDiscovery::Initial),
        expected_root: None,
        name: root.to_owned(),
        max_file_bytes: 4 * 1024 * 1024,
    };

    // Scenario 1: Matching version pin -> discovery runs, ZERO media downloads, CAS reader matches exact bytes.
    {
        let mut st = provider_state.lock().unwrap();
        st.nodes.insert(
            "sub-a".into(),
            MockTargetNode {
                target: dir_target("sub-a", "Creator A Feed", "feed-v1"),
                children: vec!["media:clip-1".into()],
                payload: Vec::new(),
            },
        );
        st.nodes.insert(
            "media:clip-1".into(),
            MockTargetNode {
                target: file_target("media:clip-1", "clip1.mp4", "pin-v1", clip1_v1.len() as u64),
                children: Vec::new(),
                payload: clip1_v1.clone(),
            },
        );
    }
    let req1 = submit_job(&scope_a, "sub-a");
    runtime.submit(req1.clone()).await.unwrap();
    let snap1 = tokio::time::timeout(
        wait,
        runtime
            .start(&req1.key, plugin_handle.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap1.state, JobState::Completed);
    assert!(
        describe_calls.load(Ordering::SeqCst) >= 1,
        "describe request must be counted separately"
    );
    assert_eq!(
        discover_calls.load(Ordering::SeqCst),
        1,
        "discovery request must be counted separately"
    );
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        0,
        "matching verified version pin must execute ZERO media downloads"
    );
    let (_, transfer_hit) = jobs.query_with_transfer(&req1.key).await.unwrap();
    assert_eq!(transfer_hit.bytes_done_total, 0);
    let proj1 = jobs.pending_projections(&req1.key, "", 16).await.unwrap();
    assert_eq!(proj1.len(), 1);
    let rec1 = proj1[0].publication.as_ref().unwrap();
    assert_eq!(rec1.effect, PublicationEffect::Unchanged);
    assert_eq!(rec1.object.item_id, file_clip1_uuid);
    assert_eq!(rec1.object.source_version, "pin-v1");
    let reused_hash = rec1.object.file.as_ref().unwrap().hash.clone();
    let mut reader1 = cas.open_reader(&reused_hash).unwrap();
    let read_back1 = reader1.read_at(0, clip1_v1.len() as u64).unwrap();
    assert_eq!(read_back1.as_ref(), clip1_v1.as_slice());
    jobs.mark_projected(&req1.key, &proj1[0].key).await.unwrap();
    jobs.compact_completed(&req1.key).await.unwrap();

    // Scenario 2: Changed version pin -> triggers REAL media download & updates CAS bytes.
    {
        let mut st = provider_state.lock().unwrap();
        st.nodes.insert(
            "media:clip-1".into(),
            MockTargetNode {
                target: file_target("media:clip-1", "clip1.mp4", "pin-v2", clip1_v2.len() as u64),
                children: Vec::new(),
                payload: clip1_v2.clone(),
            },
        );
    }
    let req2 = submit_job(&scope_a, "sub-a");
    runtime.submit(req2.clone()).await.unwrap();
    let snap2 = tokio::time::timeout(
        wait,
        runtime
            .start(&req2.key, plugin_handle.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap2.state, JobState::Completed);
    assert_eq!(discover_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        1,
        "changed version pin must trigger real media download"
    );
    let proj2 = jobs.pending_projections(&req2.key, "", 16).await.unwrap();
    assert_eq!(proj2.len(), 1);
    let rec2 = proj2[0].publication.as_ref().unwrap();
    assert_eq!(rec2.effect, PublicationEffect::Updated);
    assert_eq!(rec2.object.item_id, file_clip1_uuid);
    assert_eq!(rec2.object.revision, 2);
    assert_eq!(rec2.object.source_version, "pin-v2");
    let v2_hash = rec2.object.file.as_ref().unwrap().hash.clone();
    let mut reader2 = cas.open_reader(&v2_hash).unwrap();
    let read_back2 = reader2.read_at(0, clip1_v2.len() as u64).unwrap();
    assert_eq!(read_back2.as_ref(), clip1_v2.as_slice());
    jobs.mark_projected(&req2.key, &proj2[0].key).await.unwrap();
    jobs.compact_completed(&req2.key).await.unwrap();

    // Scenario 3a: Missing `Ready` status (post-import Ready cleared to Missing) -> refuses skip & downloads!
    store
        .item_record_file_fact(
            &space,
            &file_unready_uuid,
            &LocalFileFact {
                hash: clip_unready_hash,
                size: clip_unready_bytes.len() as u64,
                status: LocalFileStatus::Missing,
                verified_bytes: 0,
            },
            false,
        )
        .await
        .unwrap();
    {
        let mut st = provider_state.lock().unwrap();
        st.nodes.get_mut("sub-a").unwrap().children = vec!["media:clip-unready".into()];
        st.nodes.insert(
            "media:clip-unready".into(),
            MockTargetNode {
                target: file_target(
                    "media:clip-unready",
                    "unready.mp4",
                    "pin-u1",
                    clip_unready_bytes.len() as u64,
                ),
                children: Vec::new(),
                payload: clip_unready_bytes.clone(),
            },
        );
    }
    let req3a = submit_job(&scope_a, "sub-a");
    runtime.submit(req3a.clone()).await.unwrap();
    let snap3a = tokio::time::timeout(
        wait,
        runtime
            .start(&req3a.key, plugin_handle.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap3a.state, JobState::Completed);
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        2,
        "missing Ready status after registration must trigger real media download"
    );
    let proj3a = jobs.pending_projections(&req3a.key, "", 16).await.unwrap();
    assert_eq!(proj3a.len(), 1);
    jobs.mark_projected(&req3a.key, &proj3a[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req3a.key).await.unwrap();

    // Scenario 3b: Missing CAS/Ready at import time -> never pinned, triggers real media download!
    {
        let mut st = provider_state.lock().unwrap();
        st.nodes.get_mut("sub-a").unwrap().children = vec!["media:clip-nocas".into()];
        st.nodes.insert(
            "media:clip-nocas".into(),
            MockTargetNode {
                target: file_target(
                    "media:clip-nocas",
                    "nocas.mp4",
                    "pin-nocas",
                    clip_nocas_bytes.len() as u64,
                ),
                children: Vec::new(),
                payload: clip_nocas_bytes.clone(),
            },
        );
    }
    let req3b = submit_job(&scope_a, "sub-a");
    runtime.submit(req3b.clone()).await.unwrap();
    let snap3b = tokio::time::timeout(
        wait,
        runtime
            .start(&req3b.key, plugin_handle.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap3b.state, JobState::Completed);
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        3,
        "unready item missing CAS at import must trigger real media download"
    );
    let proj3b = jobs.pending_projections(&req3b.key, "", 16).await.unwrap();
    assert_eq!(proj3b.len(), 1);
    jobs.mark_projected(&req3b.key, &proj3b[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req3b.key).await.unwrap();

    // Scenario 4: Cross-account isolation — Account B requests the EXACT same `media:clip-1` + `pin-v2`
    // that is ALREADY Ready under Account A; Account B must NEVER reuse Account A's version pin!
    {
        let mut st = provider_state.lock().unwrap();
        st.nodes.insert(
            "sub-b".into(),
            MockTargetNode {
                target: dir_target("sub-b", "Creator B Feed", "feed-b-v1"),
                children: vec!["media:clip-1".into()],
                payload: Vec::new(),
            },
        );
    }
    let req4 = submit_job(&scope_b, "sub-b");
    runtime.submit(req4.clone()).await.unwrap();
    let snap4 = tokio::time::timeout(
        wait,
        runtime
            .start(&req4.key, plugin_handle.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap4.state, JobState::Completed);
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        4,
        "Account B must NEVER reuse Account A's version pin"
    );
    let proj4 = jobs.pending_projections(&req4.key, "", 16).await.unwrap();
    assert_eq!(proj4.len(), 1);
    let rec4 = proj4[0].publication.as_ref().unwrap();
    assert_eq!(rec4.effect, PublicationEffect::Created);
    assert_ne!(
        rec4.object.item_id, file_clip1_uuid,
        "Account B must materialize its own isolated File item"
    );
    assert_eq!(rec4.object.reference.publication_scope, scope_b);
    jobs.mark_projected(&req4.key, &proj4[0].key).await.unwrap();
    jobs.compact_completed(&req4.key).await.unwrap();

    // Verify full `weft-ingest` offline integrity check passes after all 4 scenarios!
    weft_ingest::offline::check(store.connection(), Some(&node_id))
        .await
        .expect("weft-ingest offline integrity check must pass");

    runtime.close().await.unwrap();
    host.close().await.unwrap();
    server_stop.cancel();
    server_task.await.unwrap();
    managed_files.close().await.unwrap();
    drop(runtime);
    drop(managed_files);
    drop(plugin_handle);
    Arc::try_unwrap(store)
        .ok()
        .expect("store drained")
        .close()
        .await
        .unwrap();
}

#[test]
fn objects_write1_gate_rejects_stale_unchanged_full_and_unbounded_recompute() {
    use super::scale_gate::{ObjectsWrite1GateInput, evaluate_objects_write1_gate};
    use trove_core::library::{
        ItemContentKind, ItemFile, ItemSummary,
        views::{EntryIdentity, ObjectsRefreshPlan, ResultUnit, ViewEntry, ViewTarget},
    };

    let new_file_id = "01950000-0000-7000-8000-000000000001";
    let new_file_hash = blake3::hash(b"live-bench-blob-0000").to_hex().to_string();
    let sample_entry = ViewEntry {
        identity: EntryIdentity::Item {
            unit: ResultUnit::Artifact,
            id: new_file_id.to_owned(),
        },
        name: new_file_hash.clone(),
        target: ViewTarget::File {
            item: ItemSummary {
                id: new_file_id.to_owned(),
                kind: ItemContentKind::File,
                types: vec!["trove:file".into()],
                title: "live-clip-0000.mp4".into(),
                file: Some(ItemFile {
                    hash: new_file_hash.clone(),
                    size: 1024,
                    media_type: "application/octet-stream".into(),
                }),
                alive: true,
            },
        },
        field_used: None,
        date_family: None,
        mtime_ns: None,
    };

    let valid_plan = ObjectsRefreshPlan::LocalTargets {
        present: vec![sample_entry.clone()],
        removed_item_ids: BTreeSet::new(),
        recomputed_rows: 1,
    };

    // 1. Stale `Unchanged` must NEVER pass even if generation stayed unchanged.
    let stale_unchanged = evaluate_objects_write1_gate(&ObjectsWrite1GateInput {
        observed_scope: "Unchanged",
        dirty_subtrees: Some(0),
        generation_before: 5,
        generation_after: 5,
        expected_new_file_id: new_file_id,
        expected_new_file_name: &new_file_hash,
        exact_new_leaf_verified: false,
        localized_plan: Some(&ObjectsRefreshPlan::Unchanged { recomputed_rows: 1 }),
        max_bounded_recomputed_rows: 1,
        enforced: true,
    });
    assert!(!stale_unchanged.passed);
    assert_eq!(stale_unchanged.expected_scope, "Partial");
    assert_eq!(stale_unchanged.observed_scope, "Unchanged");

    // 2. Unbounded `Full` rebuild must NEVER pass even if the new leaf became visible.
    let full_rebuild = evaluate_objects_write1_gate(&ObjectsWrite1GateInput {
        observed_scope: "Full",
        dirty_subtrees: None,
        generation_before: 5,
        generation_after: 6,
        expected_new_file_id: new_file_id,
        expected_new_file_name: &new_file_hash,
        exact_new_leaf_verified: true,
        localized_plan: Some(&ObjectsRefreshPlan::Full),
        max_bounded_recomputed_rows: 1,
        enforced: true,
    });
    assert!(!full_rebuild.passed);
    assert_eq!(full_rebuild.observed_scope, "Full");

    // 3. `Partial` with unbounded `recomputed_rows` (full-root scan masquerading as LocalTargets) must FAIL.
    let unbounded_local = ObjectsRefreshPlan::LocalTargets {
        present: vec![sample_entry],
        removed_item_ids: BTreeSet::new(),
        recomputed_rows: 500,
    };
    let unbounded_check = evaluate_objects_write1_gate(&ObjectsWrite1GateInput {
        observed_scope: "Partial",
        dirty_subtrees: Some(0),
        generation_before: 5,
        generation_after: 6,
        expected_new_file_id: new_file_id,
        expected_new_file_name: &new_file_hash,
        exact_new_leaf_verified: true,
        localized_plan: Some(&unbounded_local),
        max_bounded_recomputed_rows: 1,
        enforced: true,
    });
    assert!(!unbounded_check.passed);

    // 4. `Partial` with missing new leaf in the refreshed catalog view must FAIL.
    let missing_leaf = evaluate_objects_write1_gate(&ObjectsWrite1GateInput {
        observed_scope: "Partial",
        dirty_subtrees: Some(0),
        generation_before: 5,
        generation_after: 6,
        expected_new_file_id: new_file_id,
        expected_new_file_name: &new_file_hash,
        exact_new_leaf_verified: false,
        localized_plan: Some(&valid_plan),
        max_bounded_recomputed_rows: 1,
        enforced: true,
    });
    assert!(!missing_leaf.passed);

    // 5. Genuine `Partial` + advanced generation + verified new leaf + bounded `LocalTargets` PASSES.
    let ok = evaluate_objects_write1_gate(&ObjectsWrite1GateInput {
        observed_scope: "Partial",
        dirty_subtrees: Some(0),
        generation_before: 5,
        generation_after: 6,
        expected_new_file_id: new_file_id,
        expected_new_file_name: &new_file_hash,
        exact_new_leaf_verified: true,
        localized_plan: Some(&valid_plan),
        max_bounded_recomputed_rows: 1,
        enforced: true,
    });
    assert!(
        ok.passed,
        "expected valid localized Partial gate to pass: {ok:?}"
    );
    assert_eq!(ok.exact_new_leaf_verified, Some(true));
}

#[test]
fn fskit_mount_validator_rejects_ordinary_dir_and_accepts_weftfs_mount() {
    use super::bench::{
        measure_fskit_hot_stats, parse_macos_mount_table, validate_fskit_mount_path,
        verify_weftfs_mount_entries,
    };

    // 1. Live host check: an ordinary temp directory MUST be rejected fail-closed!
    let temp = tempfile::tempdir().unwrap();
    let err = validate_fskit_mount_path(temp.path())
        .expect_err("ordinary temp directory must be rejected by FSKit mount validator");
    assert!(
        err.to_string().contains("weftfs"),
        "expected weftfs error, got: {err}"
    );
    let hot_err = measure_fskit_hot_stats(temp.path(), 16)
        .expect_err("measure_fskit_hot_stats must reject ordinary temp directory");
    assert!(hot_err.to_string().contains("weftfs"));

    // 2. macOS `/sbin/mount` table parsing and deepest-mount matching checks.
    let sample_table = "\
/dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)
/dev/disk3s5 on /System/Volumes/Data (apfs, local, journaled, nobrowse)
weftfs://127.0.0.1:4321/?mount=mnt-1&token=supersecret on /Volumes/Trove Library (weftfs, local, nodev, nosuid)
/dev/disk4s1 on /Volumes/Trove Library/nested-apfs (apfs, local)
weftfs://127.0.0.1:4322/?mount=mnt-2&token=secret2 on /Volumes/FakeWeft (apfs, local)
/dev/disk4s2 on /Volumes/WrongSource (weftfs, local)
";
    let entries = parse_macos_mount_table(sample_table);
    assert_eq!(entries.len(), 6);

    // Exact weftfs mountpoint with spaces succeeds when there is no nested non-weftfs child mount.
    let clean_table = "\
/dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)
weftfs://127.0.0.1:4321/?mount=mnt-1&token=supersecret on /Volumes/Trove Library (weftfs, local, nodev, nosuid)
";
    let clean_entries = parse_macos_mount_table(clean_table);
    let exact = verify_weftfs_mount_entries(Path::new("/Volumes/Trove Library"), &clean_entries)
        .expect("exact weftfs mount must pass");
    assert_eq!(exact.fstype, "weftfs");
    assert_eq!(exact.mountpoint, PathBuf::from("/Volumes/Trove Library"));

    // Subdirectory inside a valid weftfs mount also resolves to the ancestor weftfs mount.
    let subdir = verify_weftfs_mount_entries(
        Path::new("/Volumes/Trove Library/date-type/2026-11-07"),
        &clean_entries,
    )
    .expect("subdirectory inside weftfs mount must pass");
    assert_eq!(subdir.mountpoint, PathBuf::from("/Volumes/Trove Library"));

    // Sibling prefix path MUST NOT match `/Volumes/Trove Library`.
    let sibling_err =
        verify_weftfs_mount_entries(Path::new("/Volumes/Trove Library sibling"), &clean_entries)
            .expect_err("sibling path on APFS must be rejected");
    assert!(sibling_err.to_string().contains("apfs"));

    // Ordinary directory under `/` is rejected.
    let tmp_err = verify_weftfs_mount_entries(Path::new("/private/tmp/ordinary"), &clean_entries)
        .expect_err("ordinary path under / must be rejected");
    assert!(tmp_err.to_string().contains("apfs"));

    // Nested non-weftfs child mount under `--mount-path` is rejected.
    let nested_parent_err =
        verify_weftfs_mount_entries(Path::new("/Volumes/Trove Library"), &entries)
            .expect_err("weftfs mount containing nested apfs child mount must be rejected");
    assert!(nested_parent_err.to_string().contains("nested non-weftfs"));
    let nested_child_err =
        verify_weftfs_mount_entries(Path::new("/Volumes/Trove Library/nested-apfs"), &entries)
            .expect_err("nested apfs mount must be rejected");
    assert!(nested_child_err.to_string().contains("apfs"));

    // Wrong fstype with `weftfs://` source is rejected AND token query is redacted from error.
    let fake_err = verify_weftfs_mount_entries(Path::new("/Volumes/FakeWeft"), &entries)
        .expect_err("apfs mount with weftfs:// source must be rejected");
    let fake_msg = fake_err.to_string();
    assert!(fake_msg.contains("apfs"));
    assert!(
        !fake_msg.contains("secret2"),
        "mount error must redact query tokens: {fake_msg}"
    );

    // `weftfs` fstype with non-`weftfs://` source is rejected.
    let wrong_src_err = verify_weftfs_mount_entries(Path::new("/Volumes/WrongSource"), &entries)
        .expect_err("weftfs mount without weftfs:// source must be rejected");
    assert!(wrong_src_err.to_string().contains("/dev/disk4s2"));
}

#[tokio::test]
async fn state_persists_two_phase_graph_committed_and_cas_backfill_verified_across_reopen() {
    use super::state::{
        ImportState, META_CAS_BACKFILL_TARGET_ROOT, META_CAS_BACKFILL_VERIFIED,
        META_CAS_BACKFILL_VERIFIED_AT_MS, META_GRAPH_COMMITTED, META_GRAPH_COMMITTED_AT_MS,
        ResumeFingerprint, TRANSFORM_VERSION,
    };

    let temp = tempfile::tempdir().unwrap();
    let state_path = temp.path().join("import-state.sqlite");
    let fp = ResumeFingerprint {
        bundle_sha256: "a".repeat(64),
        transform_version: TRANSFORM_VERSION.to_owned(),
        target_epoch: "11111111-1111-4111-8111-111111111111".to_owned(),
        space_id: "ws-two-phase".to_owned(),
    };

    // Fresh state starts with both two-phase flags false.
    let mut state = ImportState::open(Some(&state_path), &fp).await.unwrap();
    assert!(!state.is_graph_committed());
    assert!(!state.phase_state().cas_backfill_verified);
    assert_eq!(state.phase_state().graph_committed_at_ms, None);
    assert_eq!(state.phase_state().cas_backfill_verified_at_ms, None);
    assert_eq!(state.phase_state().cas_backfill_target_root, None);

    // Phase 1: mark graph_committed and verify persistence across reopen.
    state.mark_graph_committed(1_700_000_001_000).await.unwrap();
    assert!(state.is_graph_committed());
    assert_eq!(
        state.phase_state().graph_committed_at_ms,
        Some(1_700_000_001_000)
    );
    state.close().await.unwrap();

    let mut reopened = ImportState::open(Some(&state_path), &fp).await.unwrap();
    assert!(reopened.is_graph_committed());
    assert_eq!(
        reopened.phase_state().graph_committed_at_ms,
        Some(1_700_000_001_000)
    );
    assert!(!reopened.phase_state().cas_backfill_verified);
    assert_eq!(reopened.phase_state().cas_backfill_target_root, None);
    assert_eq!(
        reopened
            .meta_value(META_GRAPH_COMMITTED)
            .await
            .unwrap()
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        reopened
            .meta_value(META_GRAPH_COMMITTED_AT_MS)
            .await
            .unwrap()
            .as_deref(),
        Some("1700000001000")
    );

    // Empty CAS target root is rejected fail-closed.
    assert!(
        reopened
            .mark_cas_backfill_verified(1_700_000_002_000, "   ")
            .await
            .is_err()
    );

    // Phase 2: mark cas_backfill_verified bound to a canonical target root and verify across reopen.
    reopened
        .mark_cas_backfill_verified(1_700_000_002_000, "/srv/cas-a")
        .await
        .unwrap();
    reopened.close().await.unwrap();

    let mut verified = ImportState::open(Some(&state_path), &fp).await.unwrap();
    assert!(verified.is_graph_committed());
    assert!(verified.phase_state().cas_backfill_verified);
    assert_eq!(
        verified.phase_state().cas_backfill_verified_at_ms,
        Some(1_700_000_002_000)
    );
    assert_eq!(
        verified.phase_state().cas_backfill_target_root.as_deref(),
        Some("/srv/cas-a")
    );
    assert_eq!(
        verified
            .meta_value(META_CAS_BACKFILL_VERIFIED)
            .await
            .unwrap()
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        verified
            .meta_value(META_CAS_BACKFILL_VERIFIED_AT_MS)
            .await
            .unwrap()
            .as_deref(),
        Some("1700000002000")
    );
    assert_eq!(
        verified
            .meta_value(META_CAS_BACKFILL_TARGET_ROOT)
            .await
            .unwrap()
            .as_deref(),
        Some("/srv/cas-a")
    );

    // Clearing cas_backfill_verified resets CAS markers + bound target while preserving graph_committed.
    verified.clear_cas_backfill_verified().await.unwrap();
    verified.close().await.unwrap();

    let cleared = ImportState::open(Some(&state_path), &fp).await.unwrap();
    assert!(cleared.is_graph_committed());
    assert!(!cleared.phase_state().cas_backfill_verified);
    assert_eq!(cleared.phase_state().cas_backfill_verified_at_ms, None);
    assert_eq!(cleared.phase_state().cas_backfill_target_root, None);
    assert_eq!(
        cleared
            .meta_value(META_CAS_BACKFILL_VERIFIED)
            .await
            .unwrap()
            .as_deref(),
        Some("false")
    );
    assert_eq!(
        cleared
            .meta_value(META_CAS_BACKFILL_VERIFIED_AT_MS)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        cleared
            .meta_value(META_CAS_BACKFILL_TARGET_ROOT)
            .await
            .unwrap(),
        None
    );
    cleared.close().await.unwrap();
}

#[tokio::test]
async fn two_phase_graph_only_and_resumable_adopt_only_workflow() {
    use super::state::{ImportState, ResumeFingerprint, TRANSFORM_VERSION};
    use clap::Parser;

    // 1. CLI parsing verifies --graph-only, --adopt-only, and mutual exclusion.
    let parsed_graph = super::Cli::try_parse_from([
        "native_import",
        "import",
        "--bundle",
        "/tmp/bundle.sqlite",
        "--target-sqlite",
        "/tmp/target.sqlite",
        "--graph-only",
    ])
    .unwrap();
    let super::Command::Import(graph_cli) = parsed_graph.command else {
        panic!("expected Import command");
    };
    assert!(graph_cli.graph_only);
    assert!(!graph_cli.adopt_only);
    assert!(!graph_cli.views_only);

    let parsed_adopt = super::Cli::try_parse_from([
        "native_import",
        "import",
        "--bundle",
        "/tmp/bundle.sqlite",
        "--target-sqlite",
        "/tmp/target.sqlite",
        "--cas-target-root",
        "/tmp/cas",
        "--adopt-only",
    ])
    .unwrap();
    let super::Command::Import(adopt_cli) = parsed_adopt.command else {
        panic!("expected Import command");
    };
    assert!(adopt_cli.adopt_only);
    assert!(!adopt_cli.graph_only);

    for conflicting in [
        &["--graph-only", "--adopt-only"][..],
        &["--graph-only", "--views-only"][..],
        &["--adopt-only", "--views-only"][..],
    ] {
        let mut argv = vec![
            "native_import",
            "import",
            "--bundle",
            "/tmp/bundle.sqlite",
            "--target-sqlite",
            "/tmp/target.sqlite",
        ];
        argv.extend_from_slice(conflicting);
        assert!(
            super::Cli::try_parse_from(argv).is_err(),
            "conflicting flags {conflicting:?} must be rejected by CLI parser"
        );
    }

    let fx = SyntheticFixture::build().await;

    // 2. --adopt-only fails closed without --cas-target-root, with :memory:, or before graph commit.
    let mut missing_cas = fx.import_args(false);
    missing_cas.adopt_only = true;
    missing_cas.cas_target_root = None;
    let err = importer::run(missing_cas).await.unwrap_err();
    assert!(err.to_string().contains("--cas-target-root"), "got: {err}");

    let mut mem_adopt = fx.import_args(false);
    mem_adopt.adopt_only = true;
    mem_adopt.state_db = Some(PathBuf::from(":memory:"));
    let err = importer::run(mem_adopt).await.unwrap_err();
    assert!(
        err.to_string().contains("persistent --state-db"),
        "got: {err}"
    );

    let mut premature_adopt = fx.import_args(false);
    premature_adopt.adopt_only = true;
    let err = importer::run(premature_adopt).await.unwrap_err();
    assert!(
        err.to_string().contains("graph_committed=true"),
        "adopt-only before graph commit must fail closed, got: {err}"
    );

    // 3. Phase 1: --graph-only commits graph, daily views, and search immediately without CAS I/O.
    let mut graph_args = fx.import_args(true);
    graph_args.graph_only = true;
    let graph_report = importer::run(graph_args).await.unwrap();
    assert!(graph_report.graph_only);
    assert!(!graph_report.adopt_only);
    assert!(graph_report.graph_committed);
    assert!(graph_report.graph_committed_at_ms.is_some());
    assert!(!graph_report.cas_backfill_verified);
    assert_eq!(graph_report.cas_backfill_verified_at_ms, None);
    assert_eq!(graph_report.cas.unique_blobs, 0);
    assert_eq!(graph_report.cas.linked, 0);
    assert_eq!(graph_report.cas.ready_registered, 0);
    assert!(!graph_report.views.is_empty());
    assert!(graph_report.counts.files > 1);
    assert!(
        !fx.cas_target_dir.exists()
            || std::fs::read_dir(&fx.cas_target_dir)
                .unwrap()
                .next()
                .is_none(),
        "--graph-only must not write into --cas-target-root"
    );

    // Inspect persistent state DB directly to verify graph_committed=true and cas_backfill_verified=false.
    let target_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
    let owner = Owner::open_existing(&target_url).await.unwrap();
    let target_epoch = owner
        .item_state(weft_core::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: graph_report.space_id.clone(),
        })
        .await
        .unwrap()
        .epoch;
    owner.close().await.unwrap();
    let bundle = super::bundle::Bundle::open(&fx.bundle_path).await.unwrap();
    let fp = ResumeFingerprint {
        bundle_sha256: bundle.sha256().to_owned(),
        transform_version: TRANSFORM_VERSION.to_owned(),
        target_epoch,
        space_id: graph_report.space_id.clone(),
    };
    bundle.close().await.unwrap();

    let state_after_graph = ImportState::open(Some(&fx.state_db_path), &fp)
        .await
        .unwrap();
    assert!(state_after_graph.is_graph_committed());
    assert!(!state_after_graph.phase_state().cas_backfill_verified);
    state_after_graph.close().await.unwrap();

    // 4. Phase 2a: Partial CAS source root adopts available blob but leaves cas_backfill_verified=false.
    let partial_source = fx._dir.path().join("cas-partial-source");
    let (first_hash, _) = fx.blob_hashes.values().next().unwrap().clone();
    let prefix = &first_hash[..2];
    std::fs::create_dir_all(partial_source.join(prefix)).unwrap();
    std::fs::copy(
        fx.cas_source_dir.join(prefix).join(&first_hash),
        partial_source.join(prefix).join(&first_hash),
    )
    .unwrap();

    let mut partial_adopt = fx.import_args(false);
    partial_adopt.adopt_only = true;
    partial_adopt.cas_source_roots = vec![partial_source];
    partial_adopt.cas_jobs = Some(1);
    let partial_report = importer::run(partial_adopt).await.unwrap();
    assert!(partial_report.adopt_only);
    assert!(!partial_report.graph_only);
    assert!(partial_report.graph_committed);
    assert!(!partial_report.cas_backfill_verified);
    assert_eq!(partial_report.cas_backfill_verified_at_ms, None);
    assert_eq!(partial_report.cas.linked, 1);
    assert!(partial_report.cas.missing_source > 0);
    assert!(partial_report.cas.ready_registered >= 1);

    // 5. Phase 2b: Resume --adopt-only with full CAS source root + dynamic --cas-jobs 2 verifies completion.
    let mut full_adopt = fx.import_args(false);
    full_adopt.adopt_only = true;
    full_adopt.cas_jobs = Some(2);
    let full_report = importer::run(full_adopt).await.unwrap();
    let expected_canonical_cas = std::fs::canonicalize(&fx.cas_target_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(full_report.adopt_only);
    assert!(full_report.graph_committed);
    assert!(full_report.cas_backfill_verified);
    assert!(full_report.cas_backfill_verified_at_ms.is_some());
    assert_eq!(
        full_report.cas_backfill_target_root.as_deref(),
        Some(expected_canonical_cas.as_str())
    );
    assert_eq!(full_report.cas.already_present, 1);
    assert_eq!(full_report.cas.missing_source, 0);
    assert!(full_report.cas.linked > 0);
    assert!(full_report.cas.ready_already_set >= 1);
    assert!(full_report.cas.ready_registered > 0);

    let state_after_adopt = ImportState::open(Some(&fx.state_db_path), &fp)
        .await
        .unwrap();
    assert!(state_after_adopt.is_graph_committed());
    assert!(state_after_adopt.phase_state().cas_backfill_verified);
    assert!(
        state_after_adopt
            .phase_state()
            .cas_backfill_verified_at_ms
            .is_some()
    );
    assert_eq!(
        state_after_adopt
            .phase_state()
            .cas_backfill_target_root
            .as_deref(),
        Some(expected_canonical_cas.as_str())
    );
    state_after_adopt.close().await.unwrap();

    // 6. Phase 2c: Re-running --adopt-only is fully idempotent.
    let mut replay_adopt = fx.import_args(false);
    replay_adopt.adopt_only = true;
    let replay_report = importer::run(replay_adopt).await.unwrap();
    assert!(replay_report.adopt_only);
    assert!(replay_report.graph_committed);
    assert!(replay_report.cas_backfill_verified);
    assert_eq!(
        replay_report.cas_backfill_target_root.as_deref(),
        Some(expected_canonical_cas.as_str())
    );
    assert_eq!(replay_report.cas.missing_source, 0);
    assert_eq!(replay_report.cas.linked, 0);
    assert_eq!(
        replay_report.cas.already_present,
        replay_report.cas.unique_blobs
    );
    assert_eq!(replay_report.cas.ready_registered, 0);
}

#[tokio::test]
async fn graph_only_rejects_in_memory_state_db_before_mutating_target_library() {
    let fx = SyntheticFixture::build().await;
    assert!(!fx.sqlite_path.exists());

    let mut args = fx.import_args(true);
    args.graph_only = true;
    args.state_db = Some(PathBuf::from(":memory:"));

    let err = importer::run(args)
        .await
        .expect_err("--graph-only with :memory: state db must fail closed");
    assert!(
        err.to_string().contains("persistent --state-db"),
        "unexpected error: {err}"
    );
    assert!(
        !fx.sqlite_path.exists(),
        "--graph-only must reject :memory: before creating or mutating target SQLite"
    );
}

#[tokio::test]
async fn adopt_only_rejects_same_size_corrupted_existing_cas_blob_and_clears_verified_marker() {
    use super::state::{ImportState, ResumeFingerprint, TRANSFORM_VERSION};

    let fx = SyntheticFixture::build().await;

    // 1. Complete graph import + verified CAS adopt.
    let mut graph_args = fx.import_args(false);
    graph_args.graph_only = true;
    let graph_report = importer::run(graph_args).await.unwrap();
    assert!(graph_report.graph_committed);

    let mut adopt_args = fx.import_args(false);
    adopt_args.adopt_only = true;
    let ok_report = importer::run(adopt_args).await.unwrap();
    assert!(ok_report.cas_backfill_verified);

    // 2. Corrupt an existing CAS object in place with the EXACT SAME byte length.
    // Unlink-and-replace a dedicated inode so the source CAS copy remains untouched.
    let (target_hash, expected_size) = fx.blob_hashes.values().next().unwrap().clone();
    let obj_path = weft_core::files::FileStore::open(&fx.cas_target_dir)
        .unwrap()
        .ready_path(&target_hash)
        .unwrap();
    let mut corrupted = std::fs::read(&obj_path).unwrap();
    assert_eq!(corrupted.len() as u64, expected_size);
    corrupted[0] ^= 0xff;
    std::fs::remove_file(&obj_path).unwrap();
    std::fs::write(&obj_path, &corrupted).unwrap();
    assert_eq!(
        std::fs::metadata(&obj_path).unwrap().len(),
        expected_size,
        "corrupted object must have identical byte length"
    );

    // 3. Re-running --adopt-only MUST detect the same-size corruption, fail closed,
    //    and clear the persisted `cas_backfill_verified` marker.
    let mut verify_args = fx.import_args(false);
    verify_args.adopt_only = true;
    let err = importer::run(verify_args)
        .await
        .expect_err("same-size corrupt existing CAS object must not pass verification");
    assert!(
        err.to_string().contains("integrity") || err.to_string().contains("verification failed"),
        "expected integrity failure, got: {err}"
    );

    let target_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
    let owner = Owner::open_existing(&target_url).await.unwrap();
    let target_epoch = owner
        .item_state(weft_core::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: graph_report.space_id.clone(),
        })
        .await
        .unwrap()
        .epoch;
    owner.close().await.unwrap();
    let bundle = super::bundle::Bundle::open(&fx.bundle_path).await.unwrap();
    let fp = ResumeFingerprint {
        bundle_sha256: bundle.sha256().to_owned(),
        transform_version: TRANSFORM_VERSION.to_owned(),
        target_epoch,
        space_id: graph_report.space_id,
    };
    bundle.close().await.unwrap();

    let state = ImportState::open(Some(&fx.state_db_path), &fp)
        .await
        .unwrap();
    assert!(state.is_graph_committed());
    assert!(
        !state.phase_state().cas_backfill_verified,
        "corrupt CAS re-verification must leave cas_backfill_verified=false"
    );
    assert_eq!(state.phase_state().cas_backfill_verified_at_ms, None);
    assert_eq!(state.phase_state().cas_backfill_target_root, None);
    state.close().await.unwrap();
}

#[tokio::test]
async fn cas_backfill_verification_binds_target_root_and_clears_before_different_target_failure() {
    use super::state::{ImportState, ResumeFingerprint, TRANSFORM_VERSION};

    let fx = SyntheticFixture::build().await;
    let cas_a = fx._dir.path().join("cas-target-a");
    let cas_b = fx._dir.path().join("cas-target-b");
    let cas_c = fx._dir.path().join("cas-target-c");

    // 1. Commit graph and verify CAS A cleanly.
    let mut graph_args = fx.import_args(false);
    graph_args.graph_only = true;
    let graph_report = importer::run(graph_args).await.unwrap();

    let mut adopt_a = fx.import_args(false);
    adopt_a.adopt_only = true;
    adopt_a.cas_target_root = Some(cas_a.clone());
    let report_a = importer::run(adopt_a).await.unwrap();
    let canonical_a = std::fs::canonicalize(&cas_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(report_a.cas_backfill_verified);
    assert_eq!(
        report_a.cas_backfill_target_root.as_deref(),
        Some(canonical_a.as_str())
    );

    // 2. Attempt adoption into CAS B with a corrupt source file so adoption FAILS mid-scan.
    let bad_source = fx._dir.path().join("bad-source-for-b");
    let (bad_hash, bad_size) = fx.blob_hashes.values().next().unwrap().clone();
    let bad_dir = bad_source.join(&bad_hash[..2]);
    std::fs::create_dir_all(&bad_dir).unwrap();
    std::fs::write(bad_dir.join(&bad_hash), vec![0x55u8; bad_size as usize]).unwrap();

    let mut adopt_b = fx.import_args(false);
    adopt_b.adopt_only = true;
    adopt_b.cas_target_root = Some(cas_b.clone());
    adopt_b.cas_source_roots = vec![bad_source];
    adopt_b.cas_jobs = Some(1);
    let err_b = importer::run(adopt_b)
        .await
        .expect_err("corrupt source during CAS B adoption must fail");
    assert!(
        err_b.to_string().contains(&bad_hash) || err_b.to_string().contains("integrity"),
        "unexpected error for CAS B: {err_b}"
    );

    // 3. Persisted state MUST have cleared CAS A's verification BEFORE scanning CAS B
    //    so incomplete CAS B never inherits `cas_backfill_verified=true`.
    let target_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
    let owner = Owner::open_existing(&target_url).await.unwrap();
    let target_epoch = owner
        .item_state(weft_core::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: graph_report.space_id.clone(),
        })
        .await
        .unwrap()
        .epoch;
    owner.close().await.unwrap();
    let bundle = super::bundle::Bundle::open(&fx.bundle_path).await.unwrap();
    let fp = ResumeFingerprint {
        bundle_sha256: bundle.sha256().to_owned(),
        transform_version: TRANSFORM_VERSION.to_owned(),
        target_epoch,
        space_id: graph_report.space_id,
    };
    bundle.close().await.unwrap();

    let state_after_b = ImportState::open(Some(&fx.state_db_path), &fp)
        .await
        .unwrap();
    assert!(state_after_b.is_graph_committed());
    assert!(
        !state_after_b.phase_state().cas_backfill_verified,
        "failed CAS B backfill must leave cas_backfill_verified=false"
    );
    assert_eq!(
        state_after_b.phase_state().cas_backfill_verified_at_ms,
        None
    );
    assert_eq!(state_after_b.phase_state().cas_backfill_target_root, None);
    state_after_b.close().await.unwrap();

    // 4. Cleanly adopting into CAS C re-verifies and binds `cas_backfill_target_root` to CAS C.
    let mut adopt_c = fx.import_args(false);
    adopt_c.adopt_only = true;
    adopt_c.cas_target_root = Some(cas_c.clone());
    let report_c = importer::run(adopt_c).await.unwrap();
    let canonical_c = std::fs::canonicalize(&cas_c)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_ne!(canonical_a, canonical_c);
    assert!(report_c.cas_backfill_verified);
    assert_eq!(
        report_c.cas_backfill_target_root.as_deref(),
        Some(canonical_c.as_str())
    );

    let state_after_c = ImportState::open(Some(&fx.state_db_path), &fp)
        .await
        .unwrap();
    assert!(state_after_c.phase_state().cas_backfill_verified);
    assert_eq!(
        state_after_c
            .phase_state()
            .cas_backfill_target_root
            .as_deref(),
        Some(canonical_c.as_str())
    );
    state_after_c.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn save_daily_views_preserves_user_controls_rejects_ambiguous_matches_and_enforces_occ() {
    Box::pin(exercise_save_daily_views_safety()).await;
}

async fn exercise_save_daily_views_safety() {
    use super::views::{
        apply_daily_views_from_snapshot, date_type_program, read_daily_views_snapshot,
        save_daily_views,
    };
    use trove_core::library::views::{
        CREATED_VIEW, NativeViewLayout, ProviderViewSpec, ViewLayout, ViewSource, ViewSpec,
    };

    let fx = SyntheticFixture::build().await;
    let initial = importer::run(fx.import_args(true)).await.unwrap();
    let date_item_id = initial
        .views
        .iter()
        .find(|v| v.view_id == presets::DATE_TYPE_VIEW)
        .and_then(|v| v.item_id.clone())
        .expect("date-type item_id recorded");
    let native_item_id = initial
        .views
        .iter()
        .find(|v| v.view_id == presets::NATIVE_VIEW)
        .and_then(|v| v.item_id.clone())
        .expect("native item_id recorded");

    // 1. User customizes `date-type` (disabled, unpublished, subroot-restricted, renamed, Gallery layout)
    //    and `native` (unpublished, subroot-restricted).
    let sqlite_url = importer::sqlite_rwc_url(&fx.sqlite_path).unwrap();
    let owner = Owner::open_existing(&sqlite_url).await.unwrap();
    let library = Library::local(owner.clone(), "native-import-test");
    let views = library.view_store();

    let mut custom_date = views.get(date_item_id.clone()).await.unwrap();
    custom_date.enabled = false;
    custom_date.spec.name = "My Custom Date View".into();
    custom_date.spec.presentation.layout = ViewLayout::Gallery;
    custom_date.spec.source = ViewSource::Directory {
        view_id: None,
        subroot: vec!["2026-12-03".into()],
    };
    {
        let mount = custom_date.spec.mount.as_mut().unwrap();
        mount.publish = false;
        mount.subroot = vec!["2026-12-03".into()];
    }
    views
        .replace("user:customize-date-type".into(), None, custom_date.clone())
        .await
        .unwrap();

    let mut custom_native = views.get(native_item_id.clone()).await.unwrap();
    custom_native.spec.source = ViewSource::Directory {
        view_id: None,
        subroot: vec!["Provider A".into()],
    };
    {
        let mount = custom_native.spec.mount.as_mut().unwrap();
        mount.publish = false;
        mount.subroot = vec!["Provider A".into()];
    }
    views
        .replace("user:customize-native".into(), None, custom_native.clone())
        .await
        .unwrap();
    owner.close().await.unwrap();

    // 2. Re-running import with identical bundle must report `unchanged` and preserve every user setting.
    let replay = importer::run(fx.import_args(true)).await.unwrap();
    assert_eq!(
        replay
            .views
            .iter()
            .find(|v| v.view_id == presets::DATE_TYPE_VIEW)
            .unwrap()
            .action,
        "unchanged"
    );
    assert_eq!(
        replay
            .views
            .iter()
            .find(|v| v.view_id == presets::NATIVE_VIEW)
            .unwrap()
            .action,
        "unchanged"
    );

    // 3. Updating provider specs in the bundle so `--views-only` actually replaces `date-type` and
    //    `native` MUST still preserve `enabled`, `mount.publish`, `subroot`, `name`, and `layout`!
    {
        let bundle_url = importer::sqlite_rwc_url(&fx.bundle_path).unwrap();
        let bdb = Database::connect(bundle_url).await.unwrap();
        let spec_c = serde_json::json!({
            "id": "provider-c",
            "label": "Provider C",
            "short_code": "pc",
            "layout": "flat_works"
        })
        .to_string();
        bdb.execute_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "INSERT INTO provider_specs (provider_id, spec_json) VALUES (?, ?)",
            vec!["provider-c".into(), spec_c.into()],
        ))
        .await
        .unwrap();
        bdb.close().await.unwrap();
    }
    let mut views_only = fx.import_args(false);
    views_only.views_only = true;
    let updated_report = importer::run(views_only.clone()).await.unwrap();
    assert_eq!(
        updated_report
            .views
            .iter()
            .find(|v| v.view_id == presets::DATE_TYPE_VIEW)
            .unwrap()
            .action,
        "replaced"
    );
    assert_eq!(
        updated_report
            .views
            .iter()
            .find(|v| v.view_id == presets::NATIVE_VIEW)
            .unwrap()
            .action,
        "replaced"
    );

    let owner = Owner::open_existing(&sqlite_url).await.unwrap();
    let library = Library::local(owner.clone(), "native-import-test");
    let views = library.view_store();
    let after_date = views.get(date_item_id.clone()).await.unwrap();
    assert!(!after_date.enabled, "user disabled state must be preserved");
    assert_eq!(after_date.spec.name, "My Custom Date View");
    assert_eq!(after_date.spec.presentation.layout, ViewLayout::Gallery);
    let after_date_mount = after_date.spec.mount.as_ref().unwrap();
    assert!(
        !after_date_mount.publish,
        "user publish=false must be preserved across view replacement"
    );
    assert_eq!(
        after_date_mount.subroot,
        vec!["2026-12-03".to_owned()],
        "user subroot must be preserved across view replacement"
    );
    assert!(
        after_date_mount
            .definition
            .providers
            .iter()
            .any(|p| p.id == "provider-c"),
        "updated provider spec must be applied to definition"
    );

    let after_native = views.get(native_item_id.clone()).await.unwrap();
    assert!(after_native.enabled);
    let after_native_mount = after_native.spec.mount.as_ref().unwrap();
    assert!(!after_native_mount.publish);
    assert_eq!(after_native_mount.subroot, vec!["Provider A".to_owned()]);
    assert!(
        after_native_mount
            .definition
            .providers
            .iter()
            .any(|p| p.id == "provider-c")
    );

    // 4. Create a second user-owned View sharing `trove:date_type`:
    //    - Without persisted Item IDs, `save_daily_views` MUST reject the ambiguous match.
    //    - With persisted Item IDs (`--views-only` + `--state-db`), the importer targets ONLY
    //      its persisted Item ID and leaves the duplicate user View completely untouched.
    let (dup_def, dup_match) = date_type_program(&[]).unwrap();
    let dup_spec = ViewSpec::for_mount(
        "User Duplicate Date View",
        dup_def,
        dup_match,
        vec!["2026-12-01".into()],
        false,
    );
    let dup_item_id = views
        .create("user:duplicate-date-view".into(), None, dup_spec, false)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let dup_before = views.get(dup_item_id.clone()).await.unwrap();

    let extra_providers = vec![ProviderViewSpec {
        id: "provider-d".into(),
        label: "Provider D".into(),
        short_code: Some("pd".into()),
        layout: NativeViewLayout::FlatWorks,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    }];
    let ambig_err = save_daily_views(&library, &extra_providers)
        .await
        .expect_err("ambiguous matches without persisted Item IDs must fail closed");
    assert!(
        ambig_err.to_string().contains("ambiguous"),
        "expected ambiguous error message, got: {ambig_err}"
    );
    assert_eq!(
        views.get(dup_item_id.clone()).await.unwrap(),
        dup_before,
        "ambiguous failure must not mutate duplicate user view"
    );

    // 5. Concurrent version edit between snapshot and replace MUST fail with OCC conflict
    //    and NEVER silently overwrite the concurrent edit.
    let snapshot = read_daily_views_snapshot(&library).await.unwrap();
    let mut owned_ids = BTreeMap::from([
        (presets::DATE_TYPE_VIEW.to_owned(), date_item_id.clone()),
        (presets::NATIVE_VIEW.to_owned(), native_item_id.clone()),
    ]);

    let mut concurrent_edit = views.get(date_item_id.clone()).await.unwrap();
    concurrent_edit.spec.name = "Concurrent User Edit".into();
    concurrent_edit.spec.mount.as_mut().unwrap().subroot = vec!["2026-12-01".into()];
    concurrent_edit.spec.source = ViewSource::Directory {
        view_id: None,
        subroot: vec!["2026-12-01".into()],
    };
    views
        .replace("user:concurrent-edit".into(), None, concurrent_edit.clone())
        .await
        .unwrap();

    let occ_err =
        apply_daily_views_from_snapshot(&library, snapshot, &extra_providers, Some(&mut owned_ids))
            .await
            .expect_err("stale expected_version must be rejected on concurrent edit");
    assert!(
        !occ_err.to_string().is_empty(),
        "expected non-empty OCC error"
    );
    let after_occ = views.get(date_item_id.clone()).await.unwrap();
    assert_eq!(
        after_occ.spec.name, "Concurrent User Edit",
        "concurrent user edit must remain intact after OCC rejection"
    );
    assert_eq!(
        after_occ.spec.mount.as_ref().unwrap().subroot,
        vec!["2026-12-01".to_owned()]
    );
    owner.close().await.unwrap();

    // 6. `--views-only` with persisted `--state-db` resolves cleanly by Item ID even with the
    //    duplicate user view present, leaving the duplicate untouched and preserving the latest
    //    user-controlled settings on the importer-owned view.
    let disambiguated = importer::run(views_only).await.unwrap();
    assert_eq!(
        disambiguated
            .views
            .iter()
            .find(|v| v.view_id == presets::DATE_TYPE_VIEW)
            .and_then(|v| v.item_id.as_deref()),
        Some(date_item_id.as_str())
    );
    let owner = Owner::open_existing(&sqlite_url).await.unwrap();
    let library = Library::local(owner.clone(), "native-import-test");
    let views = library.view_store();
    assert_eq!(
        views.get(dup_item_id).await.unwrap(),
        dup_before,
        "persisted Item ID resolution must leave duplicate user view untouched"
    );
    let final_date = views.get(date_item_id).await.unwrap();
    assert!(!final_date.enabled);
    assert!(!final_date.spec.mount.as_ref().unwrap().publish);
    assert_eq!(
        final_date.spec.mount.as_ref().unwrap().subroot,
        vec!["2026-12-01".to_owned()]
    );
    assert_eq!(final_date.spec.name, "Concurrent User Edit");
    owner.close().await.unwrap();
}
