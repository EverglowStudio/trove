#[cfg(target_arch = "wasm32")]
#[path = "../tests/search_support/mod.rs"]
mod search_support;

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn catalog_search_contract(synthetic_works: u32) -> String {
    serde_json::to_string(
        &search_support::run("sqlite:catalog-search-contract.sqlite", synthetic_works).await,
    )
    .expect("serialize the browser search measurement")
}
