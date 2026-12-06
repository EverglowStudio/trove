#[cfg(target_os = "macos")]
use super::bench::{self, BenchArgs};
use super::{
    bundle::BoxError,
    importer::{self, ImportArgs, TargetArgs},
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
