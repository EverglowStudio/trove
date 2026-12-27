use super::*;
use trove_management::media_schedule::{DirectoryFile, LocalRss, MediaSchedule};
use weft_core::CancellationToken;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn media_feed_admin_corrects_one_revision_without_exposing_or_importing_it() {
    let h = Harness::open().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let store = &h.management.store;
    let admin = |input: Value| {
        let h = &h;
        async move {
            let out = h
                .cli(
                    &["media-feed", "--stdin"],
                    &serde_json::to_vec(&input).unwrap(),
                )
                .await;
            for data in [&out.stdout, &out.stderr] {
                let text = String::from_utf8_lossy(data);
                assert!(!text.contains("private-marker") && !text.contains("PrivateSeries"));
            }
            out
        }
    };
    let grant = |action: &str| {
        json!({
            "workspace_id":"media","action":action,"title":"PrivateSeries",
            "url":format!("{origin}/private-marker/"),"allow_local":true
        })
    };
    let preview = json_output(admin(grant("preview_directory")).await);
    assert_eq!(preview["origin"], origin);
    assert_eq!(preview["scope"], "directory_index_only");
    assert!(preview.get("subscription").is_none());
    let approved = json_output(admin(grant("approve_directory")).await);
    let id = approved["subscription"].as_str().unwrap();
    let s = MediaSchedule::open(store, "media", id).await.unwrap();
    let file = "private-marker.mkv";
    s.refresh_due_directory(&CancellationToken::new(), |_, _| async {
        Ok(vec![DirectoryFile {
            leaf: file.into(),
            length: Some(100_000),
            validator: Some("\"revision-a\"".into()),
        }])
    })
    .await
    .unwrap();
    let inspect = json!({
        "workspace_id":"media","action":"inspect_directory","subscription":id,"file":file
    });
    let before = json_output(admin(inspect.clone()).await);
    let source = before["directorySourceId"].as_str().unwrap();
    assert_eq!(source.len(), 64);
    assert_eq!(before["directoryIndex"]["scanned"], 1);
    let mut map = json!({
        "workspace_id":"media","action":"map_directory","subscription":id,"file":file,
        "source_id":source,"original_number":13,"release_order":14,
        "segments":[
          {"season":1,"number":13,"kind":"episode","edition":"v2","start_ms":0,"end_ms":5000},
          {"season":2,"number":1,"kind":"episode","edition":"v2","start_ms":5000,"end_ms":12000}
        ]
    });
    let confirmed = json_output(admin(map.clone()).await);
    let rows = confirmed["directoryIndex"]["hits"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["sourceId"], source);
    assert_eq!(rows[1]["season"], 2);
    assert_eq!(rows[1]["originalNumber"], 13);
    assert_eq!(rows[1]["edition"], "v2");
    assert_eq!(rows[1]["manual"], true);
    assert_eq!(rows[1]["startMs"], "5000");
    assert_eq!(rows[1]["endMs"], "12000");
    map["source_id"] = json!("stale");
    assert!(!admin(map).await.status.success());
    let after = json_output(admin(inspect.clone()).await);
    assert_eq!(
        after["directoryIndex"]["hits"],
        confirmed["directoryIndex"]["hits"]
    );
    json_output(
        admin(json!({
            "workspace_id":"media","subscription":id,"action":"unmap_directory",
            "file":file,"source_id":source
        }))
        .await,
    );
    assert!(s.directory_index().await.unwrap().unwrap().hits.is_empty());
    json_output(
        admin(json!({
            "workspace_id":"media","subscription":id,"action":"disable_directory"
        }))
        .await,
    );
    assert!(!admin(inspect).await.status.success());
    assert!(s.pending().await.unwrap().is_empty());
    assert!(LocalRss::list(store, "media").await.unwrap().is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    drop(s);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn directory_import_consent_is_explicit_before_first_scan_and_never_fetches() {
    let h = Harness::open().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let admin = |input: Value| {
        let h = &h;
        let origin = &origin;
        async move {
            let approves = input["action"] == "approve_directory";
            let out = h
                .cli(
                    &["media-feed", "--stdin"],
                    &serde_json::to_vec(&input).unwrap(),
                )
                .await;
            for data in [&out.stdout, &out.stderr] {
                let text = String::from_utf8_lossy(data);
                assert!(!text.contains("private-marker"));
                assert!(approves || !text.contains(origin.as_str()));
            }
            out
        }
    };
    let approved = json_output(
        admin(json!({
            "action":"approve_directory", "workspace_id":"media", "title":"private-marker",
            "url":format!("{origin}/private-marker/"), "allow_local":true
        }))
        .await,
    );
    let id = approved["subscription"].as_str().unwrap();
    let schedule = MediaSchedule::open(&h.management.store, "media", id)
        .await
        .unwrap();
    let op = |action: &str| json!({"action":action,"workspace_id":"media","subscription":id});
    let enable = "enable_directory_imports";
    let disable = "disable_directory_imports";
    for action in [enable, disable] {
        let mut invalid = op(action);
        invalid["ticket"] = json!("private-marker");
        assert!(!admin(invalid).await.status.success());
    }

    for (action, scope) in [
        (enable, "directory_episode_on_request"),
        (disable, "directory_index_only"),
        (enable, "directory_episode_on_request"),
    ] {
        assert_eq!(
            json_output(admin(op(action)).await),
            json!({"action":action,"subscription":id,"scope":scope})
        );
        assert!(schedule.directory_index().await.unwrap().is_none());
        assert!(schedule.pending().await.unwrap().is_empty());
    }

    json_output(admin(op("disable_directory")).await);
    assert!(!admin(op(enable)).await.status.success());
    assert!(!admin(op("inspect_directory")).await.status.success());
    assert_eq!(
        json_output(admin(op("enable_directory")).await)["scope"],
        "directory_index_only"
    );
    assert!(schedule.directory_index().await.unwrap().is_none());
    assert!(schedule.pending().await.unwrap().is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    drop(schedule);
    assert!(h.finish().await.is_none());
}
