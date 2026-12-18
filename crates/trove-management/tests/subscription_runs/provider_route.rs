use super::*;
use serde_json::{Value, json};

const PROVIDER: &str = "management-fixture";

fn mutation(id: &str, revision: u64, route: Value) -> Vec<u8> {
    let mut policy = json!({"id": id, "workspaceId": SPACE, "provider": PROVIDER});
    if route.is_null() {
        policy["inherit"] = json!(true);
    } else {
        policy["route"] = route;
    }
    serde_json::to_vec(&json!({
        "commandId": super::id(),
        "expectedRevision": revision.to_string(),
        "record": {"subscriptionProviderRoute": policy}
    }))
    .unwrap()
}

async fn put_policy(h: &Harness, input: &[u8]) -> Value {
    let reply = h.cli(&["mutate"], input).await;
    assert!(
        reply.status.success(),
        "{}",
        String::from_utf8_lossy(&reply.stderr)
    );
    serde_json::from_slice(&reply.stdout).unwrap()
}

async fn create(client: &rpc::UnixClient, draft: &SubscriptionDraft) -> SubscriptionKey {
    client
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .key
        .into_option()
        .unwrap()
}

async fn seed(client: &rpc::UnixClient, key: &SubscriptionKey) -> SubscriptionEntry {
    client
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"head-1".to_vec(),
            skip_keys: vec!["skipped".into()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
}

async fn enable(client: &rpc::UnixClient, key: &SubscriptionKey) {
    client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            key: Some(key.clone()).into(),
            command_id: id(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn first_finished(client: &rpc::UnixClient, key: &SubscriptionKey) -> SubscriptionRun {
    until(async || {
        client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .runs
            .into_iter()
            .find(|run| run.finished_at_ms.is_some())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn provider_route_from_cli_applies_to_new_occurrences_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("data.db").display());
    let h = Harness::database(Some(database.clone())).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let node = h.platform.identity().await.unwrap();
    let mut old_draft = draft(&node);
    old_draft.config.route_policy = SubscriptionRoute::Node("unused-source-selection".into());
    let old = create(&client, &old_draft).await;
    let old_entry = seed(&client, &old).await;

    let policy = id();
    let request = mutation(&policy, 0, json!({"direct": true}));
    assert_eq!(put_policy(&h, &request).await["record"]["revision"], "1");
    assert_eq!(put_policy(&h, &request).await["duplicate"], true);
    let after_policy = client
        .get_subscription(old.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(after_policy.key, old_entry.key);
    assert_eq!(after_policy.draft_json, old_entry.draft_json);
    assert_eq!(after_policy.runtime, old_entry.runtime);
    assert_eq!(after_policy.revision, old_entry.revision);
    assert_eq!(
        after_policy
            .effective_route
            .as_option()
            .and_then(|r| r.source.as_known()),
        Some(EffectiveRouteSource::ProviderOverride)
    );
    assert_eq!(
        after_policy
            .effective_route
            .as_option()
            .and_then(|r| r.choice.as_option())
            .and_then(|c| c.selection.as_ref()),
        Some(&route_choice::Selection::Direct(true))
    );
    let outside = h
        .cli(
            &[
                "routes",
                "provider",
                PROVIDER,
                "--workspace",
                "other-library",
            ],
            b"",
        )
        .await;
    assert!(!outside.status.success());

    h.management.start_scheduler(SPACE);
    enable(&client, &old).await;
    // The real plugin only accepts a Direct lease for this fixture. Its Read
    // keeps the admitted command active while the next selection is edited.
    let (mut reader, _) = tokio::time::timeout(Duration::from_secs(15), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reader.read_u8().await.unwrap(), b's');
    put_policy(
        &h,
        &mutation(&policy, 1, json!({"node": "unavailable-future-route"})),
    )
    .await;
    reader.write_u8(b'r').await.unwrap();
    drop(reader);
    let old_run = first_finished(&client, &old).await;
    assert_eq!(old_run.state, "completed");
    assert_eq!(old_run.published, 1);
    assert_eq!(old_run.previous_checkpoint, b"head-1");
    assert_eq!(old_run.committed_checkpoint, b"head-2");
    drop(client);
    assert!(h.finish().await.is_none());

    let h = Harness::database(Some(database)).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let shown = h
        .cli(&["routes", "provider", PROVIDER, "--workspace", SPACE], b"")
        .await;
    assert!(shown.status.success());
    let read: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(
        read["subscriptionProviderRoute"]["route"]["node"],
        "unavailable-future-route"
    );

    // The actual CLI stdin omits the route entirely, just like an operator
    // creating a subscription after choosing a route once for the provider.
    let command = id();
    let reply = h
        .cli(
            &[
                "subscription",
                "ensure",
                "--workspace",
                SPACE,
                "--command-id",
                &command,
            ],
            &serde_json::to_vec(&json!({
                "kind": "public_identity",
                "title": "Inherited",
                "source_provider": PROVIDER,
                "external_id": {"namespace": "fixture", "value": "subscription-auth"},
                "config": {"enabled": false, "interval_secs": 3600, "execution_node_id": node}
            }))
            .unwrap(),
        )
        .await;
    assert!(
        reply.status.success(),
        "{}",
        String::from_utf8_lossy(&reply.stderr)
    );
    let entry: SubscriptionEntry = serde_json::from_slice(&reply.stdout).unwrap();
    let next = entry.key.into_option().unwrap();
    let expected = seed(&client, &next).await;
    h.management.start_scheduler(SPACE);
    enable(&client, &next).await;
    let failed = first_finished(&client, &next).await;
    assert_eq!(failed.state, "failed");
    assert_eq!(failed.published, 0);
    assert_eq!(
        failed.diagnostic_label.as_deref(),
        Some("connect/unavailable")
    );
    assert_eq!(failed.previous_checkpoint, expected.runtime.checkpoint);
    let next_entry = client.get_subscription(next).await.unwrap().into_owned();
    assert_eq!(next_entry.runtime.checkpoint, expected.runtime.checkpoint);
    assert_eq!(next_entry.runtime.skip_keys, expected.runtime.skip_keys);
    let stored: Value = serde_json::from_slice(&next_entry.draft_json).unwrap();
    assert!(stored["config"].get("route_policy").is_none());
    let parsed: SubscriptionDraft = serde_json::from_value(stored).unwrap();
    assert_eq!(parsed.config.route_policy, SubscriptionRoute::Inherit);
    assert_eq!(first_finished(&client, &old).await, old_run);
    put_policy(&h, &mutation(&policy, 2, Value::Null)).await;
    drop(client);
    let _ = h.finish().await;
}
