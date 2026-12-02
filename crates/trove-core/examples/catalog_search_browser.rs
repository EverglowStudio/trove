#[cfg(target_arch = "wasm32")]
#[path = "../tests/search_support/mod.rs"]
mod search_support;

#[cfg(target_arch = "wasm32")]
#[path = "../../../tools/trove-bench/src/catalog_search/corpus.rs"]
mod corpus;
#[cfg(target_arch = "wasm32")]
#[path = "../../../tools/trove-bench/src/catalog_search/sample.rs"]
mod sample;

#[cfg(target_arch = "wasm32")]
const DATABASE: &str = "sqlite:catalog-search-contract.sqlite";
#[cfg(target_arch = "wasm32")]
const PROBE_DATABASE: &str = "sqlite:catalog-search-probe.sqlite";

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_contract(synthetic_works: u32) -> String {
    serde_json::to_string(&search_support::run(DATABASE, synthetic_works).await)
        .expect("serialize the browser search measurement")
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_reopen() -> bool {
    search_support::reopen_in_worker(DATABASE).await
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_probe_prepare(rows: u32) -> String {
    use serde_json::json;
    use trove_core::library::Library;
    use web_time::Instant;
    use weft_core::service::Owner;

    let owner = Owner::open(PROBE_DATABASE).await.unwrap();
    let library = Library::local(owner.clone(), "catalog-search-probe");
    let start = Instant::now();
    corpus::seed(&library, rows).await.unwrap();
    let seed_ms = sample::milliseconds(start);
    let start = Instant::now();
    let version = library.catalog().rebuild_search().await.unwrap();
    let rebuild_ms = sample::milliseconds(start);
    let state = library.state().await.unwrap();
    let index_size = sample::index_size(&owner, &library.space().workspace_id)
        .await
        .unwrap();
    owner.close().await.unwrap();
    assert_eq!(index_size.documents, i64::from(rows + corpus::FIXED_ITEMS));
    json!({"corpus_version": corpus::CORPUS_VERSION, "generated_items": rows, "graph_items": state.item_count,
        "index_size": index_size, "seed_ms": seed_ms, "rebuild_ms": rebuild_ms, "version": version,
        "queries": sample::QUERIES.len()}).to_string()
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_probe_measure(cold_case: Option<usize>, rounds: u32) -> String {
    use serde_json::json;
    use trove_core::library::Library;
    use web_time::Instant;
    use weft_core::service::Owner;

    let start = Instant::now();
    let owner = Owner::open(PROBE_DATABASE).await.unwrap();
    let library = Library::local(owner.clone(), "catalog-search-probe");
    let result = if let Some(case) = cold_case {
        let measured = sample::read(&library, case).await.unwrap();
        json!({"sample": measured, "opened_and_query_ms": sample::milliseconds(start)})
    } else {
        json!(sample::hot(&library, rounds).await.unwrap())
    };
    owner.close().await.unwrap();
    result.to_string()
}
