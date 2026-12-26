#![cfg(not(target_arch = "wasm32"))]
//! Scale probe on isolated, disposable SQLite and PostgreSQL projections.
//! Real playback records go through Library. Only unrelated background rows
//! are multiplied in SQL; they are never synced, reopened or used for writes.
use std::time::Instant;
use trove_core::library::{
    Library,
    catalog::{
        Record, WORK_TYPE,
        facts::ALIASES_PROPERTY,
        record_mutation,
        search::{SearchField, SearchMatch},
    },
    media::{MediaSource, PlaybackStart},
};
use weft_core::service::Owner;
use weft_storage::{
    db,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Expr, ExprTrait, Func, Query},
    },
};

async fn background(owner: &Owner, library: &Library) {
    // Distinct works with a shared title, localized alias and release code.
    // Querying any one of those terms must yield 40 + 5 unique hits.
    let samples = (0..45)
        .map(|n| {
            record_mutation(
                format!("work-{n}"),
                Record {
                    type_id: WORK_TYPE.into(),
                    title: format!("海港档案 {n}"),
                    external_id: None,
                    properties: [(
                        ALIASES_PROPERTY.into(),
                        serde_json::json!(["林间故事", "RKX-417"]),
                    )]
                    .into(),
                },
            )
            .unwrap()
        })
        .collect();
    library
        .apply("search-samples".into(), None, samples)
        .await
        .unwrap();
    library
        .apply(
            "seed-work".into(),
            None,
            vec![
                record_mutation(
                    "work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Background".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    owner
        .storage_write(|store| {
            Box::pin(async move {
                let db = store.connection();
                let backend = db.get_database_backend();
                let random_id = || match backend {
                    DbBackend::Sqlite => Func::cust("randomblob").arg(16),
                    DbBackend::Postgres => {
                        Func::cust("uuid_send").arg(Func::cust("gen_random_uuid"))
                    }
                    _ => unreachable!(),
                };
                let items = "weft_item";
                let edges = "weft_item_edge";
                let types = "weft_item_type";
                let seed = db!(db.query_one(
                    &Query::select()
                        .column("local_id")
                        .from(items)
                        .and_where(Expr::col("title").eq("Background"))
                        .to_owned()
                ))
                .unwrap()
                .unwrap()
                .try_get::<i64>("", "local_id")
                .unwrap();
                let mut count = 1u64;
                // One series, 45 search samples and 99,954 background works.
                while count < 99_954 {
                    let cols = [
                        "space_id",
                        "shuffle_key",
                        "doc_id",
                        "created_by",
                        "kind",
                        "types",
                        "alive",
                        "projected_bytes",
                        "valid_from",
                        "title",
                        "title_sort",
                        "properties",
                    ];
                    let rows = Query::select()
                        .columns(cols)
                        .expr(random_id())
                        .from(items)
                        .and_where(Expr::col("local_id").gte(seed))
                        .limit(std::cmp::min(99_954 - count, count))
                        .to_owned();
                    let mut insert = Query::insert();
                    insert
                        .into_table(items)
                        .columns(cols.into_iter().chain(["item_id"]))
                        .select_from(rows)
                        .unwrap();
                    let n = db!(db.execute(&insert)).unwrap().rows_affected();
                    assert!(n > 0);
                    count += n;
                }
                let title = Expr::col("local_id").cast_as("text");
                let sort = match backend {
                    DbBackend::Sqlite => title.clone().cast_as("blob"),
                    DbBackend::Postgres => Func::cust("convert_to")
                        .args([title.clone(), Expr::val("UTF8")])
                        .into(),
                    _ => unreachable!(),
                };
                let labels = Query::update()
                    .table(items)
                    .value("title", title)
                    .value("title_sort", sort)
                    .and_where(Expr::col("local_id").gte(seed))
                    .to_owned();
                assert_eq!(db!(db.execute(&labels)).unwrap().rows_affected(), 99_954);
                let rows = Query::select()
                    .column(("w", "space_id"))
                    .column(("t", "owner_kind"))
                    .column(("w", "local_id"))
                    .column(("t", "type_id"))
                    .from_as(items, "w")
                    .from_as(types, "t")
                    .and_where(Expr::col(("t", "owner_key")).eq(seed))
                    .and_where(Expr::col(("w", "local_id")).gt(seed))
                    .to_owned();
                let mut insert = Query::insert();
                insert
                    .into_table(types)
                    .columns(["space_id", "owner_kind", "owner_key", "type_id"])
                    .select_from(rows)
                    .unwrap();
                assert_eq!(
                    db!(db.execute(&insert)).unwrap().rows_affected(),
                    2 * 99_953
                );
                // Eleven existing work-to-artifact relations provide the edge shape.
                let foreground = db!(db.query_one(
                    &Query::select()
                        .expr_as(Func::count(Expr::val(1)), "n")
                        .from(edges)
                        .to_owned()
                ))
                .unwrap()
                .unwrap()
                .try_get::<i64>("", "n")
                .unwrap();
                let templates = Query::select()
                    .column("local_id")
                    .from(edges)
                    .and_where(
                        Expr::col("parent_key").in_subquery(
                            Query::select()
                                .column("local_id")
                                .from(items)
                                .and_where(Expr::col("title").eq("Series"))
                                .to_owned(),
                        ),
                    )
                    .limit(11)
                    .to_owned();
                let cols = [
                    "space_id",
                    "doc_id",
                    "created_by",
                    "child_id",
                    "child_key",
                    "relation_id",
                    "types",
                    "position",
                    "alive",
                    "projected_bytes",
                    "valid_from",
                    "name",
                    "properties",
                ];
                let rows = Query::select()
                    .columns(cols.map(|c| ("e", c)))
                    .expr(random_id())
                    .column(("w", "item_id"))
                    .column(("w", "local_id"))
                    .from_as(edges, "e")
                    .from_as(items, "w")
                    .and_where(Expr::col(("e", "local_id")).in_subquery(templates))
                    .and_where(Expr::col(("w", "local_id")).gte(seed))
                    .limit((1_000_000 - foreground) as u64)
                    .to_owned();
                let mut insert = Query::insert();
                insert
                    .into_table(edges)
                    .columns(
                        cols.into_iter()
                            .chain(["edge_id", "parent_id", "parent_key"]),
                    )
                    .select_from(rows)
                    .unwrap();
                assert_eq!(
                    db!(db.execute(&insert)).unwrap().rows_affected() + foreground as u64,
                    1_000_000
                );
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "isolated SQLite scale probe with 100k works and one million edges"]
async fn sqlite_media_scale() {
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", dir.path().join("scale.db").display()))
        .await
        .unwrap();
    Box::pin(scale(owner, "SQLite")).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an empty isolated PostgreSQL test database"]
async fn postgres_media_scale() {
    let url = std::env::var("TROVE_MEDIA_TEST_DATABASE_URL").unwrap();
    Owner::migrate(&url).await.unwrap();
    let store = weft_storage::Store::open_existing(&url).await.unwrap();
    trove_core::library::catalog::search::provision_search_index(&store)
        .await
        .unwrap();
    store.close().await.unwrap();
    Box::pin(scale(
        Owner::open_existing(&url).await.unwrap(),
        "PostgreSQL",
    ))
    .await;
}

async fn scale(owner: std::sync::Arc<Owner>, backend: &str) {
    let started = Instant::now();
    let library = Library::local(owner.clone(), "media-scale");
    let media = library.media();
    media.initialize().await.unwrap();
    let mut expected = vec![];
    for i in 0..45 {
        let src = MediaSource {
            instance: "fixture".into(),
            work: "series".into(),
            season: "1".into(),
            episode: format!("{i:02}"),
            cut: "main".into(),
            source: "public".into(),
            revision: "1".into(),
        };
        let binding = media.register(&src, "Series").await.unwrap();
        let session = media
            .start(&binding.clip_id, "phone", PlaybackStart::Resume)
            .await
            .unwrap();
        media.save(&session, 1, 100 + i, false).await.unwrap();
        expected.push(binding.clip_id);
    }
    background(&owner, &library).await;
    let build_ms = started.elapsed().as_millis();
    let page = media.continue_page(String::new()).await.unwrap();
    assert_eq!(page.rows.len(), 40);
    let next = media.continue_page(page.next.unwrap()).await.unwrap();
    assert_eq!(next.rows.len(), 5);
    assert!(next.next.is_none());
    let ids: Vec<_> = page
        .rows
        .into_iter()
        .chain(next.rows)
        .map(|r| r.clip.clip_id)
        .collect();
    assert!(ids.iter().eq(expected.iter().rev()));
    let mut timings = vec![];
    for _ in 0..100 {
        let start = Instant::now();
        let result = media.continue_page(String::new()).await.unwrap();
        timings.push(start.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(result.rows.len(), 40);
        assert_eq!(result.rows[0].sessions[0].position_ms, 144);
    }
    timings.sort_by(f64::total_cmp);
    println!(
        "{backend} works=100000 edges=1000000 active_clips=45 build_ms={build_ms} samples=100 page=40 p50_ms={:.3} p95_ms={:.3} max_ms={:.3}",
        timings[49], timings[94], timings[99]
    );
    Box::pin(search_scale(&library, &owner, backend)).await;
    drop(library);
    owner.close().await.unwrap();
}

async fn search_scale(library: &Library, owner: &Owner, backend: &str) {
    let media = library.media();
    let started = Instant::now();
    let ready = library.catalog().warm_search().await.unwrap();
    assert!(ready.ready);
    let docs = owner
        .storage(|store| {
            Box::pin(async move {
                let stmt = Query::select()
                    .expr_as(Func::count(Expr::val(1)), "n")
                    .from("trove_search_document")
                    .and_where(Expr::col("workspace").eq("media-scale"))
                    .to_owned();
                Ok(db!(store.connection().query_one(&stmt))
                    .unwrap()
                    .unwrap()
                    .try_get::<i64>("", "n")
                    .unwrap())
            })
        })
        .await
        .unwrap();
    println!(
        "{backend} indexed_docs={docs} warmup_ms={}",
        started.elapsed().as_millis()
    );
    assert!(docs >= 100_000);
    for (label, text, field) in [
        ("title", "海港档案", SearchField::Title),
        ("alias", "林间故事", SearchField::Alias),
        ("release", "rkx417", SearchField::Alias),
    ] {
        let first = media.search(text, String::new()).await.unwrap();
        assert_eq!(first.total, 45);
        assert_eq!(first.hits.len(), 40);
        let tail = media
            .search(text, first.next.clone().unwrap())
            .await
            .unwrap();
        assert_eq!(tail.hits.len(), 5);
        assert!(tail.next.is_none());
        let mut ids = std::collections::BTreeSet::new();
        for hit in first.hits.iter().chain(tail.hits.iter()) {
            assert!(ids.insert(&hit.item_id));
            assert_eq!(hit.field, field);
            if label == "release" {
                assert_eq!(hit.matched_as, SearchMatch::Identifier);
            }
        }
        let mut timings = vec![];
        for _ in 0..100 {
            let start = Instant::now();
            let page = media.search(text, String::new()).await.unwrap();
            timings.push(start.elapsed().as_secs_f64() * 1000.0);
            assert_eq!(page, first);
        }
        timings.sort_by(f64::total_cmp);
        println!(
            "{backend} search={label} matches=45 samples=100 page=40 p50_ms={:.3} p95_ms={:.3} max_ms={:.3}",
            timings[49], timings[94], timings[99]
        );
    }
}
