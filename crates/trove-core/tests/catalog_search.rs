#![cfg(not(target_arch = "wasm32"))]

mod search_support;

#[tokio::test]
async fn sqlite_catalog_search() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("search.sqlite").display());
    println!(
        "{}",
        serde_json::to_string(&search_support::run(&url).await).unwrap()
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated, initialized PostgreSQL database"]
async fn postgres_catalog_search() {
    let url = std::env::var("TROVE_SEARCH_TEST_DATABASE_URL").unwrap();
    weft_storage::Store::migrate(&url).await.unwrap();
    println!(
        "{}",
        serde_json::to_string(&search_support::run(&url).await).unwrap()
    );
}
