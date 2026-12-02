use super::{NasHost, support};
use std::path::Path;
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, Record, WORK_TYPE,
        search::{SearchPage, SearchRequest, provision_search_index, validate_search_index},
    },
};
use trove_host::TroveHost;
use weft_core::{ErrorCode, client::Client, items::ItemQueryScope};
use weft_storage::{
    Store,
    sea_orm::{ConnectionTrait, sea_query::Index},
};

fn request(text: &str) -> SearchRequest {
    SearchRequest {
        text: text.into(),
        scope: ItemQueryScope::All,
        predicate: Default::default(),
        after: String::new(),
        limit: 20,
    }
}

async fn seed(library: &Library, title: &str) -> String {
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    catalog
        .create(
            support::id(),
            Record {
                title: title.into(),
                type_id: WORK_TYPE.into(),
                external_id: Some(ExternalId {
                    namespace: "fixture.public".into(),
                    value: "AB-012".into(),
                }),
                properties: Default::default(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone()
}

fn cli() -> tokio::process::Command {
    tokio::process::Command::new(
        std::env::var_os("TROVE_TEST_CATALOG_SEARCH_CLI").expect("prebuilt trove CLI required"),
    )
}

async fn run_cli(mut cli: tokio::process::Command, workspace: &str, text: &str) -> SearchPage {
    let output = cli
        .args(["catalog", "--workspace", workspace, "search", text])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn remote_cli(url: &str, token: &Path, cert: &Path) -> tokio::process::Command {
    let mut command = cli();
    command
        .args(["--remote", url, "--library-token-file"])
        .arg(token)
        .arg("--trusted-cert-file")
        .arg(cert);
    command
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the actual CLI binary in TROVE_TEST_CATALOG_SEARCH_CLI"]
async fn native_product_search_uses_platform_socket_and_reopens() {
    let scratch = tempfile::tempdir_in("/tmp").unwrap();
    let config = support::mac(&scratch.path().join("host"));
    let host = TroveHost::initialize(config.clone()).await.unwrap();
    let library = Library::local(host.files().owner(), "native-search");
    let item = seed(&library, "重庆夜景").await;
    let endpoints = host.listen().unwrap();
    let mut command = cli();
    command.arg("--socket").arg(&endpoints.platform);
    let first = run_cli(command, "native-search", "重庆yj").await;
    assert_eq!(first.total, 1);
    assert_eq!(first.hits[0].item_id, item);
    host.close().await.unwrap();

    let host = TroveHost::open(config).await.unwrap();
    let endpoints = host.listen().unwrap();
    let mut command = cli();
    command.arg("--socket").arg(&endpoints.platform);
    assert_eq!(run_cli(command, "native-search", "重庆yj").await, first);
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_TEST_DATABASE_URL_FILE for an empty isolated PG and TROVE_TEST_CATALOG_SEARCH_CLI"]
async fn postgres_nas_search_uses_library_bearer_and_exits_on_missing_layout() {
    let scratch = tempfile::tempdir_in("/tmp").unwrap();
    let input = support::input(scratch.path());
    let mut config = input.config;
    let wrong = scratch.path().join("management-only");
    support::write(
        &wrong,
        b"fictional-management-capability-0123456789abcdef\n",
    );
    config.management_token_file = Some(wrong.clone());
    let workspace = config.workspace_id.as_str();
    let outcome = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-nas"))
        .arg("--config")
        .arg(&input.path)
        .arg("init")
        .output()
        .await
        .unwrap();
    assert!(
        outcome.status.success(),
        "{}",
        String::from_utf8_lossy(&outcome.stderr)
    );
    let host = NasHost::open(config.clone()).await.unwrap();
    let library = Library::local(host.owner().clone(), workspace);
    let id = seed(&library, "重庆夜景").await;
    let foreign = Library::local(host.owner().clone(), "other-library");
    seed(&foreign, "重庆夜景").await;
    let url = format!("https://{}", host.endpoints().unwrap().listen);
    let token = scratch.path().join("cli-library");
    support::write(&token, support::TOKEN.as_bytes());
    let cert = scratch.path().join("certificate.pem");
    let first = run_cli(remote_cli(&url, &token, &cert), workspace, "chongqign").await;
    assert_eq!(first.total, 1);
    assert_eq!(first.hits[0].item_id, id);
    let denied = Library::new(
        Client::peer(&url, &input.cert, support::TOKEN).unwrap(),
        "other-library",
    );
    assert_eq!(
        denied
            .catalog()
            .search(request("重庆"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let response = remote_cli(&url, &wrong, &cert)
        .args(["catalog", "--workspace", workspace, "search", "重庆"])
        .output()
        .await
        .unwrap();
    assert!(!response.status.success());
    assert!(response.stdout.is_empty());
    assert!(String::from_utf8_lossy(&response.stderr).contains("Unauthenticated"));
    host.close().await.unwrap();

    let host = NasHost::open(config.clone()).await.unwrap();
    let url = format!("https://{}", host.endpoints().unwrap().listen);
    assert_eq!(
        run_cli(remote_cli(&url, &token, &cert), workspace, "chongqign").await,
        first
    );
    host.close().await.unwrap();

    let store = Store::open_existing(&config.database_url().unwrap())
        .await
        .unwrap();
    store
        .connection()
        .execute(Index::drop().name("trove_search_dependency_item"))
        .await
        .unwrap();
    let failed = NasHost::open(config.clone())
        .await
        .err()
        .expect("strict reopen must reject an incomplete search layout");
    assert!(matches!(failed, super::host_support::Error::Connect(error)
        if error.code == ErrorCode::FailedPrecondition));
    assert_eq!(
        validate_search_index(&store).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    provision_search_index(&store).await.unwrap();
    store.close().await.unwrap();
    let host = NasHost::open(config).await.unwrap();
    host.close().await.unwrap();
}
