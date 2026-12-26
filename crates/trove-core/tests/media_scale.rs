#![cfg(not(target_arch = "wasm32"))]
//! Read-only scale probe on an isolated, disposable SQLite projection.
//! Real playback records go through Library. Only unrelated background rows
//! are multiplied in SQL; they are never synced, reopened or used for writes.
use std::time::Instant;
use trove_core::library::{
    Library,
    catalog::{Record, WORK_TYPE, record_mutation},
    media::{MediaSource, PlaybackStart},
};
use weft_core::service::Owner;
use weft_storage::{
    db,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Expr, ExprTrait, Func, Query},
    },
};

async fn background(owner: &Owner, library: &Library) {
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
                // One foreground work and 99,999 background works.
                while count < 99_999 {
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
                        .expr(Func::cust("randomblob").arg(16))
                        .from(items)
                        .and_where(Expr::col("local_id").gte(seed))
                        .limit(std::cmp::min(99_999 - count, count))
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
                    2 * 99_998
                );
                // Ten existing work-to-artifact relations provide the edge shape.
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
                    .limit(10)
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
                    .expr(Func::cust("randomblob").arg(16))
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
async fn continue_scale() {
    let started = Instant::now();
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", dir.path().join("scale.db").display()))
        .await
        .unwrap();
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
        "SQLite works=100000 edges=1000000 active_clips=45 build_ms={build_ms} samples=100 page=40 p50_ms={:.3} p95_ms={:.3} max_ms={:.3}",
        timings[49], timings[94], timings[99]
    );
    drop(library);
    owner.close().await.unwrap();
}
