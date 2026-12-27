use super::*;
use trove_management::media_schedule::{LocalRss, MediaSchedule};

async fn feed(h: &Harness, input: Value) -> Output {
    let out = h
        .cli(
            &["media-feed", "--stdin"],
            &serde_json::to_vec(&input).unwrap(),
        )
        .await;
    for bytes in [&out.stdout, &out.stderr] {
        let text = String::from_utf8_lossy(bytes);
        assert!(!text.contains("private-marker") && !text.contains("PrivateSeries"));
    }
    out
}

fn revision(schedule: &Value) -> &str {
    schedule["revision"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap()
}

fn edit(id: &str, schedule: &Value, change: Value) -> Value {
    json!({
        "action":"edit_schedule", "workspace_id":"media", "subscription":id,
        "revision":revision(schedule), "change":change
    })
}

async fn inspect(h: &Harness, id: &str) -> Value {
    let input = json!({"action":"inspect_schedule","workspace_id":"media","subscription":id});
    json_output(feed(h, input).await)["schedule"].clone()
}

async fn apply(h: &Harness, id: &str, before: &Value, change: Value) -> Value {
    let out = json_output(feed(h, edit(id, before, change)).await);
    let after = inspect(h, id).await;
    assert_eq!(out["schedule"], after);
    assert_ne!(revision(before), revision(&after));
    after
}

async fn check_grants(
    h: &Harness,
    id: &str,
    schedule: &Value,
    can_check: bool,
    manual: bool,
    automatic: bool,
) {
    let rows = LocalRss::list(&h.management.store, "media").await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.id, id);
    for (field, actual, expected) in [
        ("canCheck", row.can_check, can_check),
        ("manual", row.manual_imports, manual),
        ("automatic", row.next_poll_ms.is_some(), automatic),
    ] {
        // ProtoJSON omits false flags by default.
        assert_eq!(
            schedule.get(field).is_some_and(|v| v.as_bool().unwrap()),
            expected,
            "{field}"
        );
        assert_eq!(actual, expected, "{field}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn media_feed_schedule_requires_current_rules_and_explicit_authority() {
    let h = Harness::open().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let approve = json!({
        "action":"approve", "workspace_id":"media", "title":"PrivateSeries",
        "url":format!("http://{}/private-marker/feed", listener.local_addr().unwrap())
    });
    let approved = json_output(feed(&h, approve).await);
    let id = approved["subscription"].as_str().unwrap();
    let automatic = |enabled: bool| json!({"kind":"automatic","enabled":enabled});
    let series = |scope: &str| json!({"kind":"series","scope":scope});
    let season = |scope: &str| json!({"kind":"season","season":2,"scope":scope});
    let initial = inspect(&h, id).await;
    assert_eq!(initial["series"], "all");
    check_grants(&h, id, &initial, true, true, false).await;

    let new = apply(&h, id, &initial, series("new")).await;
    assert_eq!(new["series"], "new");
    check_grants(&h, id, &new, true, false, false).await;

    // Both snapshots allow checks, so a paused rule cannot mask a stale write.
    for change in [automatic(true), series("off")] {
        assert!(!feed(&h, edit(id, &initial, change)).await.status.success());
        assert_eq!(inspect(&h, id).await, new);
    }
    for invalid in [
        series("inherit"),
        json!({"kind":"season","season":0,"scope":"all"}),
        json!({"kind":"add","season":1,"numbers":[2,2]}),
        json!({"kind":"add","season":1,"numbers":[0]}),
        json!({"kind":"filters","height":123,"simplified_chinese":true,"subtitle_group":"Team"}),
    ] {
        assert!(!feed(&h, edit(id, &new, invalid)).await.status.success());
        assert_eq!(inspect(&h, id).await, new);
    }

    let mut current = apply(&h, id, &new, automatic(true)).await;
    check_grants(&h, id, &current, true, false, true).await;
    for scope in ["off", "all", "new"] {
        current = apply(&h, id, &current, season(scope)).await;
        assert_eq!(current["series"], "new");
        assert_eq!(current["seasons"], json!([{"season":2,"scope":scope}]));
        check_grants(&h, id, &current, true, false, false).await;
    }
    current = apply(&h, id, &current, season("inherit")).await;
    assert!(current.get("seasons").is_none_or(|v| v == &json!([])));
    current = apply(&h, id, &current, series("off")).await;
    assert_eq!(current["series"], "off");
    check_grants(&h, id, &current, false, false, false).await;
    assert!(
        !feed(&h, edit(id, &current, automatic(true)))
            .await
            .status
            .success()
    );
    assert_eq!(inspect(&h, id).await, current);

    let picks = apply(
        &h,
        id,
        &current,
        json!({"kind":"add","season":1,"numbers":[2,3]}),
    )
    .await;
    assert_eq!(picks["series"], "off");
    assert_eq!(
        picks["picks"],
        json!([{"season":1,"number":2},{"season":1,"number":3}])
    );
    check_grants(&h, id, &picks, true, false, false).await;
    let running = apply(&h, id, &picks, automatic(true)).await;
    check_grants(&h, id, &running, true, false, true).await;
    let filters =
        json!({"kind":"filters","height":1080,"simplified_chinese":true,"subtitle_group":"Team"});
    let filtered = apply(&h, id, &running, filters).await;
    assert_eq!(filtered["height"], 1080);
    assert_eq!(filtered["simplifiedChinese"], true);
    assert_eq!(filtered["subtitleGroup"], "Team");
    assert_eq!(filtered["picks"], picks["picks"]);
    // Filter edits keep an existing automatic poll at its original deadline.
    check_grants(&h, id, &filtered, true, false, true).await;

    let all = apply(&h, id, &filtered, series("all")).await;
    assert_eq!(all["series"], "all");
    assert!(all.get("picks").is_none_or(|v| v == &json!([])));
    check_grants(&h, id, &all, true, false, false).await;
    let enabled = apply(&h, id, &all, automatic(true)).await;
    check_grants(&h, id, &enabled, true, false, true).await;
    let stopped = apply(&h, id, &enabled, automatic(false)).await;
    check_grants(&h, id, &stopped, true, false, false).await;
    assert!(
        !feed(&h, edit(id, &all, automatic(true)))
            .await
            .status
            .success()
    );
    assert_eq!(inspect(&h, id).await, stopped);

    let store = &h.management.store;
    assert!(
        MediaSchedule::import_candidates(store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    let schedule = MediaSchedule::open(store, "media", id).await.unwrap();
    assert!(schedule.pending().await.unwrap().is_empty());
    drop(schedule);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_err()
    );
    assert!(h.finish().await.is_none());
}
