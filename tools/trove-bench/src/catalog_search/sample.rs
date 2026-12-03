use serde::Serialize;
use std::collections::BTreeSet;
use trove_core::library::{ItemQueryScope, Library, catalog::search::SearchRequest};
use web_time::Instant;
use weft_core::{ConnectError, service::Owner};
use weft_storage::{
    db,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Expr, Func, Query},
    },
};

pub const QUERIES: &[(&str, &str)] = &[
    ("han_one", "夜"),
    ("han_two", "城市"),
    ("original", "重庆夜景"),
    ("pinyin", "chongqing"),
    ("initials", "cqyj"),
    ("mixed", "重庆yj"),
    ("transposed", "chongqign"),
    ("polyphonic", "zhongliang"),
    ("latin", "archive"),
    ("identifier", "AB012"),
    ("different_digits", "AB021"),
];

#[derive(Serialize)]
pub struct Sample {
    pub query: &'static str,
    pub latency_ms: f64,
    pub total: u64,
    pub returned: usize,
    pub page_digest: String,
}

#[derive(Serialize)]
pub struct IndexSize {
    pub documents: i64,
    pub logical_bytes: i64,
}

pub async fn index_size(owner: &Owner, workspace: &str) -> Result<IndexSize, ConnectError> {
    use weft_storage::sea_orm::sea_query::ExprTrait;
    let workspace = workspace.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let failed = |_| ConnectError::internal("benchmark index size unavailable");
                let conn = store.connection();
                let mut size = IndexSize {
                    documents: 0,
                    logical_bytes: 0,
                };
                for (table, columns) in [
                    (
                        "trove_search_document",
                        &["workspace", "item_id", "body"][..],
                    ),
                    (
                        "trove_search_posting",
                        &["workspace", "token", "item_id"][..],
                    ),
                    (
                        "trove_search_literal",
                        &["workspace", "term", "item_id", "priority"][..],
                    ),
                    (
                        "trove_search_dependency",
                        &["workspace", "source_id", "item_id"][..],
                    ),
                ] {
                    let length = |column: &'static str| {
                        if column == "priority" {
                            return Expr::val(4);
                        }
                        if conn.get_database_backend() == DbBackend::Postgres {
                            Expr::from(Func::cust("octet_length").arg(Expr::col(column)))
                        } else {
                            Expr::from(Func::cust("length").arg(Expr::col(column).cast_as("blob")))
                        }
                    };
                    let len = columns
                        .iter()
                        .fold(Expr::val(0), |size, &col| size.add(length(col)));
                    let stmt = Query::select()
                        .expr_as(Func::count(Expr::val(1)), "count")
                        .expr_as(Func::sum(len), "bytes")
                        .from(table)
                        .and_where(Expr::col("workspace").eq(&workspace))
                        .to_owned();
                    let row = db!(conn.query_one(&stmt))
                        .map_err(failed)?
                        .ok_or_else(|| ConnectError::internal("benchmark index size absent"))?;
                    if table == "trove_search_document" {
                        size.documents = row.try_get("", "count").map_err(failed)?;
                    }
                    size.logical_bytes += row
                        .try_get::<Option<i64>>("", "bytes")
                        .map_err(failed)?
                        .unwrap_or_default();
                }
                Ok(size)
            })
        })
        .await
}

pub fn milliseconds(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1_000.0
}

pub async fn read(library: &Library, case: usize) -> Result<Sample, ConnectError> {
    let (query, text) = QUERIES
        .get(case)
        .copied()
        .ok_or_else(|| ConnectError::invalid_argument("invalid benchmark query"))?;
    let start = Instant::now();
    let page = library
        .catalog()
        .search(SearchRequest {
            text: text.into(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            after: String::new(),
            limit: 20,
        })
        .await?;
    let latency_ms = milliseconds(start);
    let number_is_first = page.hits.first().is_some_and(|hit| hit.title == "重庆夜景");
    let unique: BTreeSet<_> = page.hits.iter().map(|hit| &hit.item_id).collect();
    if (query == "identifier" && (!number_is_first || page.total != 1))
        || (query == "different_digits" && page.total != 0)
        || (query != "different_digits" && page.total == 0)
        || page.hits.len() as u64 != page.total.min(20)
        || unique.len() != page.hits.len()
        || page.next.is_some() != (page.total > 20)
    {
        return Err(ConnectError::failed_precondition(
            "benchmark query returned unexpected results",
        ));
    }
    let encoded = serde_json::to_vec(&page.hits)
        .map_err(|_| ConnectError::internal("encode measured search page"))?;
    Ok(Sample {
        query,
        latency_ms,
        total: page.total,
        returned: unique.len(),
        page_digest: blake3::hash(&encoded).to_hex().to_string(),
    })
}

pub async fn hot(library: &Library, rounds: u32) -> Result<Vec<Sample>, ConnectError> {
    for case in 0..QUERIES.len() {
        read(library, case).await?;
    }
    let mut samples = Vec::new();
    for _ in 0..rounds {
        for case in 0..QUERIES.len() {
            samples.push(read(library, case).await?);
        }
    }
    Ok(samples)
}
