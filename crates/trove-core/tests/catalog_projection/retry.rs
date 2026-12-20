use super::*;
use connectrpc::{Response, Router, handler_fn};
use std::sync::Arc;
use weft_core::{
    CancellationToken, ConnectError,
    client::Client,
    items::{ApplyItems, ItemError},
    proto::weft::items::v1 as wire,
    rpc,
    server::serve_tcp_service,
};

fn router(owner: &Arc<Owner>) -> Router {
    rpc::router(rpc::Handler::Owner {
        owner: owner.clone(),
        allow_proxy: true,
    })
    .allow_overrides()
}

async fn project_through(router: Router, file: &str, data: &[u8]) -> Result<(), ConnectError> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let client = Client::http(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_tcp_service(
        listener,
        rpc::configured_service(router),
        stop.clone(),
    ));
    let result = Library::new(client, SPACE)
        .catalog()
        .project_publication(PROVIDER, file, data)
        .await;
    stop.cancel();
    server.await.unwrap().unwrap();
    result
}

#[tokio::test]
async fn unchanged_version_returns_the_original_command_conflict_without_replay() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Arc::new(Library::local(owner.clone(), SPACE));
    library.catalog().initialize().await.unwrap();
    let file = publish(&library, &manifest, "file.bin").await;
    let before = library.state().await.unwrap();
    let writer = library.clone();
    let published = file.clone();
    let router = router(&owner).route(
        "weft.items.v1.ItemService",
        "Apply",
        handler_fn(move |_, request: wire::ApplyRequest| {
            let writer = writer.clone();
            let published = published.clone();
            async move {
                let request = ApplyItems::try_from(request)?;
                // A no-op reserves the command ID with a different payload without advancing the graph.
                let original = writer
                    .apply(
                        request.command_id.clone(),
                        None,
                        vec![ItemMutation::SetProperty {
                            item: ItemRef::Id(published),
                            key: "fixture:absent".into(),
                            value: None,
                        }],
                    )
                    .await?;
                if original.receipt.duplicate {
                    return Err(ConnectError::failed_precondition(
                        "retried a stable command conflict",
                    ));
                }
                let result = writer
                    .apply(
                        request.command_id,
                        request.expected_version,
                        request.mutations,
                    )
                    .await?;
                Response::ok(wire::MutationResult::try_from(result)?)
            }
        }),
    );
    let error = project_through(
        router,
        &file,
        &serde_json::to_vec(&envelope("media/0")).unwrap(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    assert_eq!(error.message, Some(ItemError::Conflict.to_string()));
    assert_eq!(library.state().await.unwrap(), before);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn consecutive_version_changes_bound_both_optimistic_writes_and_no_op_replays() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Arc::new(Library::local(owner.clone(), SPACE));
    library.catalog().initialize().await.unwrap();
    let file = publish(&library, &manifest, "file.bin").await;
    let data = serde_json::to_vec(&envelope("media/0")).unwrap();
    for replay in [false, true] {
        if replay {
            library
                .catalog()
                .project_publication(PROVIDER, &file, &data)
                .await
                .unwrap();
        }
        let before = library.state().await.unwrap();
        let start = before.change_head;
        let writer = library.clone();
        let published = file.clone();
        let max_attempts =
            trove_core::library::catalog::projection::MAX_PROJECTION_CAS_RETRIES as u64 + 1;
        let router = router(&owner).route(
            "weft.items.v1.ItemService",
            "Get",
            handler_fn(move |_, request: wire::ItemKey| {
                let writer = writer.clone();
                let published = published.clone();
                async move {
                    if request.id == published {
                        // Race the projection after it has captured its version, including on replay.
                        let head = writer.state().await?.change_head;
                        if head >= start + max_attempts {
                            return Err(ConnectError::failed_precondition(
                                "unexpected projection attempt beyond retry bound",
                            ));
                        }
                        writer
                            .apply(
                                format!("edit-{head}"),
                                None,
                                vec![ItemMutation::SetTitle {
                                    item: ItemRef::Id(published),
                                    title: format!("title-{head}"),
                                }],
                            )
                            .await?;
                    }
                    Response::ok(wire::Item::try_from(writer.get(request.id).await?)?)
                }
            }),
        );
        assert_eq!(
            project_through(router, &file, &data)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
        let after = library.state().await.unwrap();
        assert_eq!(after.change_head, start + max_attempts);
        assert_eq!(
            (after.item_count, after.edge_count),
            (before.item_count, before.edge_count)
        );
    }
    let ready = library.state().await.unwrap();
    library
        .catalog()
        .project_publication(PROVIDER, &file, &data)
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap(), ready);
    drop(library);
    owner.close().await.unwrap();
}
