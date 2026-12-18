#![cfg(unix)]

use trove_core::library::{
    Library,
    catalog::{
        ExternalId, Record, WORK_TYPE,
        search::{SearchKind, SearchPage, SearchService},
    },
};
use weft_core::{CancellationToken, rpc, server::serve_unix_service, service::Owner};

#[tokio::test]
async fn catalog_search_cli_uses_the_authorized_library_router() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("library.db").display()
    ))
    .await
    .unwrap();
    let workspace = "search-cli";
    let library = Library::local(owner.clone(), workspace);
    library.catalog().initialize().await.unwrap();
    let created = library
        .catalog()
        .create(
            "search-cli-fixture".into(),
            Record {
                title: "重庆夜景".into(),
                type_id: WORK_TYPE.into(),
                external_id: Some(ExternalId {
                    namespace: "fixture.public".into(),
                    value: "AB-012".into(),
                }),
                properties: Default::default(),
            },
        )
        .await
        .unwrap();

    let socket = temp.path().join("platform.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let platform = rpc::router(rpc::Handler::for_workspace(
        owner.clone(),
        false,
        "trove",
        workspace,
    ));
    let router = SearchService::for_workspace(owner.clone(), workspace.into()).register(platform);
    let server = tokio::spawn(serve_unix_service(
        listener,
        rpc::configured_service(router),
        stop.clone(),
    ));
    let command = |workspace, query| {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove"));
        command.arg("--socket").arg(&socket).args([
            "catalog",
            "--workspace",
            workspace,
            "search",
            query,
        ]);
        command
    };
    for query in ["重庆yj", "chongqign", "AB012"] {
        let result = command(workspace, query).output().await.unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let page: SearchPage = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.hits[0].item_id, created.created_items["record"]);
        assert_eq!(page.hits[0].kind, SearchKind::Work);
    }
    let denied = command("other-library", "重庆").output().await.unwrap();
    assert!(!denied.status.success());
    assert!(denied.stdout.is_empty());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("code=PermissionDenied"));

    stop.cancel();
    server.await.unwrap().unwrap();
    owner.close().await.unwrap();
}
