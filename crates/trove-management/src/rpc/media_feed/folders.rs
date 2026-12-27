use super::*;
use serde_json::json;

fn request(command: serde_json::Value) -> MediaFeedAdminInput {
    MediaFeedAdminInput {
        private_json: serde_json::to_vec(&command).unwrap(),
        ..Default::default()
    }
}

#[tokio::test]
async fn directory_preview_only_lists_the_approved_collection() {
    let host =
        crate::w2s_contracts::TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), None)
            .await;
    let management = &host.management;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let mut command = json!({
        "action": "preview_directory", "workspace_id": "media", "season": 1,
        "title": "Series", "url": format!("{origin}/one/"), "allow_local": true
    });
    let preview = admin(management.clone(), request(command.clone()))
        .await
        .unwrap();
    assert_eq!(preview.origin, origin);
    assert_eq!(preview.scope, "directory_index_only");
    assert!(preview.subscription.is_empty());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    for (field, value) in [
        ("allow_local", json!(false)),
        ("season", json!(0)),
        ("url", json!(format!("{origin}/one/?private"))),
        ("url", json!(format!("{origin}/one/#anchor"))),
        ("url", json!("http://invalid.example/")),
        ("url", json!("https://account:@invalid.example/")),
        ("url", json!("https://invalid.example/item.mp4")),
        ("enable_download", json!(true)),
    ] {
        let mut invalid = command.clone();
        invalid[field] = value;
        assert!(admin(management.clone(), request(invalid)).await.is_err());
    }
    command["action"] = json!("approve_directory");
    let approved = admin(management.clone(), request(command.clone()))
        .await
        .unwrap();
    assert!(!approved.subscription.is_empty());
    assert_eq!(approved.scope, "directory_index_only");
    let op = |action: &str| {
        request(
            json!({"action":action, "workspace_id":"media","subscription":approved.subscription}),
        )
    };
    for action in ["refresh", "enable", "disable"] {
        assert!(admin(management.clone(), op(action)).await.is_err());
    }
    let inspect = || admin(management.clone(), op("inspect_directory"));
    assert!(inspect().await.unwrap().directory_index.is_unset());
    let schedule = MediaSchedule::open(&management.store, "media", &approved.subscription)
        .await
        .unwrap();
    let source = schedule
        .refresh_due_directory(&weft_core::CancellationToken::new(), |_, _| async {
            Ok(vec![crate::media_schedule::DirectoryFile {
                leaf: "Series S01E02v2 1080p.mkv".into(),
                length: Some(2048),
                validator: Some("private-validator".into()),
            }])
        })
        .await
        .unwrap();
    let receipt = inspect().await.unwrap();
    assert_eq!(receipt.action, "inspect_directory");
    assert_eq!(receipt.scope, "directory_index_only");
    assert!(receipt.origin.is_empty());
    assert_eq!(receipt.subscription, approved.subscription);
    let index = receipt.directory_index.as_option().unwrap();
    assert_eq!(index.indexed_at_ms, source.indexed_at_ms);
    assert_eq!(index.matched_at_ms, source.matched_at_ms);
    assert_eq!(index.scanned, 1);
    let [hit] = index.hits.as_slice() else {
        panic!("expected a single exact hit")
    };
    assert_eq!((hit.season, hit.number, hit.edition.as_str()), (1, 2, "v2"));
    assert_eq!(hit.source_id, source.hits[0].source_id);
    assert_eq!(hit.source_id.len(), 64);
    assert!(hit.source_id.bytes().all(|v| v.is_ascii_hexdigit()));
    let lookup = request(json!({
        "workspace_id":"media","action":"inspect_directory","subscription":approved.subscription,
        "file":"Series S01E02v2 1080p.mkv"
    }));
    let located = admin(management.clone(), lookup).await.unwrap();
    assert_eq!(located.scope, "directory_index_only");
    assert_eq!(located.directory_source_id, hit.source_id);
    assert!(schedule.pending().await.unwrap().is_empty());
    drop(schedule);
    admin(management.clone(), op("disable_directory"))
        .await
        .unwrap();
    assert!(matches!(inspect().await, Err(Error::Disabled)));
    assert!(admin(management.clone(), request(command)).await.is_err());
    admin(management.clone(), op("enable_directory"))
        .await
        .unwrap();
    assert!(inspect().await.unwrap().directory_index.is_unset());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    host.close().await;
}

#[tokio::test]
async fn generic_edits_cannot_strand_local_grants_or_acknowledge_an_undrained_scan() {
    use std::time::Duration;
    use tokio::time::timeout;
    use weft_core::CancellationToken;
    let host =
        crate::w2s_contracts::TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), None)
            .await;
    let management = &host.management;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let dir = admin(
        management.clone(),
        request(json!({
            "action":"approve_directory", "workspace_id":"media", "title":"Series",
            "season":1,"allow_local":true,"url":format!("{origin}/folder/")
        })),
    )
    .await
    .unwrap()
    .subscription;
    let rss=admin(management.clone(),request(json!({
        "action":"approve","workspace_id":"media","title":"Series","url":format!("{origin}/feed")
    }))).await.unwrap().subscription;
    let schedule = MediaSchedule::open(&management.store, "media", &dir)
        .await
        .unwrap();
    let (ready, entered) = tokio::sync::oneshot::channel();
    let drained = CancellationToken::new();
    let scan = tokio::spawn({
        let schedule = schedule.clone();
        let drained = drained.clone();
        async move {
            schedule
                .refresh_due_directory(&CancellationToken::new(), move |_, stop| async move {
                    let _ = ready.send(());
                    stop.cancelled().await;
                    drained.cancel();
                    Err(Error::Closed)
                })
                .await
        }
    });
    let wait = Duration::from_secs(8);
    timeout(wait, entered).await.unwrap().unwrap();
    for sub in [&dir, &rss] {
        let key = SubscriptionKey {
            workspace_id: "media".into(),
            item_id: sub.clone(),
            ..Default::default()
        };
        let library = management.store.library("media").unwrap();
        let before = library.catalog().subscription(sub.clone()).await.unwrap();
        let command = || uuid::Uuid::now_v7().to_string();
        for enabled in [false, true] {
            let result = timeout(
                wait,
                management.set_subscription_enabled(SetSubscriptionEnabledRequest {
                    command_id: command(),
                    key: Some(key.clone()).into(),
                    enabled,
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
            assert!(
                result.is_err(),
                "generic toggle accepted enabled={enabled}, drained={}",
                drained.is_cancelled()
            );
        }
        let mut config = before.subscription.config.clone();
        config.interval_secs += 1;
        let result = management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: command(),
                key: Some(key).into(),
                expected_revision: before.revision,
                config_json: serde_json::to_vec(&config).unwrap(),
                ..Default::default()
            })
            .await;
        assert!(result.is_err());
        assert_eq!(
            library
                .catalog()
                .subscription(sub.clone())
                .await
                .unwrap()
                .revision,
            before.revision
        );
        assert!(!drained.is_cancelled());
    }
    let change = |action: &str| {
        admin(
            management.clone(),
            request(json!({
                "workspace_id":"media","action":action,"subscription":dir
            })),
        )
    };
    timeout(wait, change("disable_directory"))
        .await
        .unwrap()
        .unwrap();
    assert!(drained.is_cancelled());
    assert!(scan.await.unwrap().is_err());
    change("enable_directory").await.unwrap();
    schedule
        .refresh_due_directory(&CancellationToken::new(), |_, _| async { Ok(vec![]) })
        .await
        .unwrap();
    assert!(schedule.directory_index().await.unwrap().is_some());
    drop(schedule);
    host.close().await;
}
