#![cfg(not(target_arch = "wasm32"))]

mod search_support;

fn generated_works() -> u32 {
    std::env::var("TROVE_SEARCH_FIXTURE_ITEMS").map_or(0, |value| value.parse().unwrap())
}

#[tokio::test]
async fn sqlite_catalog_search() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("search.sqlite").display());
    println!(
        "{}",
        serde_json::to_string(&search_support::run(&url, generated_works()).await).unwrap()
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated, initialized PostgreSQL database"]
async fn postgres_catalog_search() {
    let url = std::env::var("TROVE_SEARCH_TEST_DATABASE_URL").unwrap();
    weft_storage::Store::migrate(&url).await.unwrap();
    let store = weft_storage::Store::open_existing(&url).await.unwrap();
    trove_core::library::catalog::search::provision_search_index(&store)
        .await
        .unwrap();
    store.close().await.unwrap();
    println!(
        "{}",
        serde_json::to_string(&search_support::run(&url, generated_works()).await).unwrap()
    );
}
