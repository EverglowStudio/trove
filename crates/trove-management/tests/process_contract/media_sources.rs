use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn media_feed_admin_can_order_local_sources_without_granting_imports() {
    let h = Harness::open().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let call = |input: Value| {
        let h = &h;
        async move {
            let output = h
                .cli(
                    &["media-feed", "--stdin"],
                    &serde_json::to_vec(&input).unwrap(),
                )
                .await;
            for bytes in [&output.stdout, &output.stderr] {
                assert!(!String::from_utf8_lossy(bytes).contains("private-marker"));
            }
            output
        }
    };
    let granted=json_output(call(json!({"action":"approve","workspace_id":"media","title":"Series","url":format!("{origin}/private-marker/a")})).await);
    let id = granted["subscription"].as_str().unwrap();
    let list = json!({"action":"list_sources","workspace_id":"media","subscription":id});
    let one = json_output(call(list.clone()).await);
    let a = one["feeds"][0]["key"].as_str().unwrap();
    let edit = |order: Vec<&str>, change: Value| {
        json!({
            "action":"edit_source","workspace_id":"media","subscription":id,
            "expected":order,"change":change
        })
    };
    let add = edit(
        vec![a],
        json!({"kind":"add","url":format!("{origin}/private-marker/b")}),
    );
    let two = json_output(call(add.clone()).await);
    let b = two["feeds"][1]["key"].as_str().unwrap();
    assert_ne!(a, b);
    assert_eq!(two["feeds"][1]["origin"], origin);
    assert!(!call(add).await.status.success());
    let prefer = edit(vec![a, b], json!({"kind":"prefer","key":b}));
    let moved = json_output(call(prefer).await);
    assert_eq!(moved["feeds"][0]["key"], b);
    let remove = edit(vec![b, a], json!({"kind":"remove","key":a}));
    let removed = json_output(call(remove).await);
    assert_eq!(removed["feeds"].as_array().unwrap().len(), 1);
    let current = json_output(call(list).await);
    assert_eq!(current["feeds"], removed["feeds"]);
    let refresh = json!({"action":"refresh","workspace_id":"media","subscription":id});
    assert!(!call(refresh).await.status.success());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), listener.accept())
            .await
            .is_err()
    );
    assert!(h.finish().await.is_none());
}
