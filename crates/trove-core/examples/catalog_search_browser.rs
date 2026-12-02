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
fn browser_error(phase: &str, error: impl std::fmt::Display) -> wasm_bindgen::JsValue {
    wasm_bindgen::JsValue::from_str(&format!("{phase}: {error}"))
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_probe_prepare(rows: u32) -> Result<String, wasm_bindgen::JsValue> {
    use serde_json::json;
    use trove_core::library::Library;
    use web_time::Instant;
    use weft_core::service::Owner;

    let owner = Owner::open(PROBE_DATABASE)
        .await
        .map_err(|error| browser_error("open corpus", error))?;
    let library = Library::local(owner.clone(), "catalog-search-probe");
    let result = async {
        let start = Instant::now();
        corpus::seed(&library, rows)
            .await
            .map_err(|error| browser_error("seed corpus", error))?;
        let seed_ms = sample::milliseconds(start);
        let start = Instant::now();
        let version = library
            .catalog()
            .rebuild_search()
            .await
            .map_err(|error| browser_error("rebuild search index", error))?;
        let rebuild_ms = sample::milliseconds(start);
        let state = library
            .state()
            .await
            .map_err(|error| browser_error("read corpus state", error))?;
        let index_size = sample::index_size(&owner, &library.space().workspace_id)
            .await
            .map_err(|error| browser_error("measure search index", error))?;
        let expected = i64::from(rows + corpus::FIXED_ITEMS);
        if index_size.documents != expected {
            return Err(browser_error(
                "measure search index",
                format_args!(
                    "expected {expected} documents, found {}",
                    index_size.documents
                ),
            ));
        }
        Ok(
            json!({"corpus_version": corpus::CORPUS_VERSION, "generated_items": rows,
            "graph_items": state.item_count, "index_size": index_size, "seed_ms": seed_ms,
            "rebuild_ms": rebuild_ms, "version": version, "queries": sample::QUERIES.len()})
            .to_string(),
        )
    }
    .await;
    let closed = owner.close().await;
    let result = result?;
    closed.map_err(|error| browser_error("close corpus", error))?;
    Ok(result)
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_probe_measure(
    cold_case: Option<usize>,
    rounds: u32,
) -> Result<String, wasm_bindgen::JsValue> {
    use serde_json::json;
    use trove_core::library::Library;
    use web_time::Instant;
    use weft_core::service::Owner;

    let start = Instant::now();
    let owner = Owner::open(PROBE_DATABASE)
        .await
        .map_err(|error| browser_error("reopen corpus", error))?;
    let library = Library::local(owner.clone(), "catalog-search-probe");
    let result = if let Some(case) = cold_case {
        sample::read(&library, case).await.map(|sample| {
            json!({ "sample": sample, "opened_and_query_ms": sample::milliseconds(start) })
        })
    } else {
        sample::hot(&library, rounds)
            .await
            .map(|samples| json!(samples))
    };
    let closed = owner.close().await;
    let result = result.map_err(|error| browser_error("query corpus", error))?;
    closed.map_err(|error| browser_error("close corpus", error))?;
    Ok(result.to_string())
}
