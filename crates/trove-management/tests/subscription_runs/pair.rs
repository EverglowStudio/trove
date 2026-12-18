use super::*;
use trove_core::library::Library;
use weft_core::{
    CancellationToken, lan,
    proto::weft::items::v1::{ItemSpaceKey, PairRequest},
    service::Owner,
};

async fn wait_for_pair(nas: &Library, mac: &Library) {
    until(async || {
        let nas = nas.state().await.unwrap();
        let mac = mac.state().await.unwrap();
        (nas.pending == 0 && mac.pending == 0 && nas.applied_version == mac.applied_version)
            .then_some(())
    })
    .await;
}

async fn disconnected_pair(database: Option<String>) {
    if let Some(url) = &database {
        Owner::migrate(url).await.unwrap();
    }
    let h = Harness::database(database).await;
    let rpc = rpc::connect(&h.socket).await.unwrap();
    let original = draft("previous-peer");
    let entry = rpc
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&original).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let key = entry.key.into_option().unwrap();
    let nas = Library::local(h.route_owner.clone(), SPACE);
    let mac_url = format!("sqlite:{}", h.root.path().join("mac.sqlite").display());
    let mac_owner = Owner::open(&mac_url).await.unwrap();
    let mac = Library::local(mac_owner.clone(), SPACE);
    assert_ne!(
        nas.state().await.unwrap().peer_id,
        mac.state().await.unwrap().peer_id
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let token = id();
    let stop = CancellationToken::new();
    let expected_space = nas.space();
    let authorize: weft_core::rpc::ItemSpaceAuthorizer = std::sync::Arc::new(move |_, space| {
        if *space == expected_space {
            Ok(())
        } else {
            Err(weft_core::ConnectError::permission_denied("space mismatch"))
        }
    });
    let server = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        h.route_owner.clone(),
        authorize,
        stop.clone(),
        lan::AccessConfig::new(&token).unwrap(),
    ));
    let mut pair = PairRequest {
        pairing_id: "catalog-fields".into(),
        scope: Some(ItemSpaceKey {
            app_id: nas.space().app_id,
            workspace_id: SPACE.into(),
            ..Default::default()
        })
        .into(),
        base_url: endpoint,
        bearer_token: token,
        ssh_loopback: true,
        enabled: true,
        ..Default::default()
    };
    mac_owner.item_pair(pair.clone()).await.unwrap();
    wait_for_pair(&nas, &mac).await;
    pair.enabled = false;
    assert_eq!(
        mac_owner.item_pair(pair.clone()).await.unwrap().phase,
        "Disabled"
    );

    h.management.start_scheduler(SPACE);
    let mut rev = entry.revision;
    let mut moved = original.config.clone();
    moved.execution_node_id = "assigned-peer".into();
    moved.filters.include_tags = vec!["from-nas".into()];
    let reassign = update(&key, rev, &moved);
    rev = rpc
        .update_subscription(reassign.clone())
        .await
        .unwrap()
        .into_owned()
        .revision;
    let mut enabled = moved.clone();
    enabled.enabled = true;
    rpc.update_subscription(update(&key, rev, &enabled))
        .await
        .unwrap();
    let active = until(async || {
        h.management
            .store
            .pull_subscription_assignments("assigned-peer", "", 1)
            .await
            .unwrap()
            .pop()
    })
    .await;
    let active_id = &active.request.key.command_id;
    let offline = mac
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    assert_eq!(offline.subscription.config, original.config);
    let mut offline_rev = offline.revision;
    let mut interval = offline.subscription.config;
    // More offline interval edits than NAS assignment edits exercise a stale writer
    // winning the old whole-object register, independently of the replica IDs.
    let mut interval_command = String::new();
    let mut interval_expected_rev = 0;
    for seconds in [30, 20, 10, 1] {
        interval.interval_secs = seconds;
        interval_command = id();
        interval_expected_rev = offline_rev;
        let updated = mac
            .catalog()
            .update_subscription(
                interval_command.clone(),
                key.item_id.clone(),
                offline_rev,
                interval.clone(),
                false,
            )
            .await
            .unwrap();
        offline_rev = updated.revision;
    }
    assert_eq!(
        nas.catalog()
            .subscription(key.item_id.clone())
            .await
            .unwrap()
            .subscription
            .config,
        enabled
    );

    pair.enabled = true;
    mac_owner.item_pair(pair).await.unwrap();
    wait_for_pair(&nas, &mac).await;
    let mut merged = enabled.clone();
    merged.interval_secs = interval.interval_secs;
    for replica in [&nas, &mac] {
        let item = replica
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .unwrap();
        assert_eq!(item.subscription.config, merged);
        let receipt = replica
            .catalog()
            .subscription_update_receipt(
                &reassign.command_id,
                &key.item_id,
                reassign.expected_revision,
                &moved,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.subscription.config, moved);
    }

    let replay = UpdateSubscriptionRequest {
        command_id: interval_command,
        ..update(&key, interval_expected_rev, &interval)
    };
    let receipt = rpc
        .update_subscription(replay.clone())
        .await
        .unwrap()
        .into_owned();
    let old: SubscriptionDraft = serde_json::from_slice(&receipt.draft_json).unwrap();
    assert_eq!(old.config, interval);
    assert_eq!(receipt.runtime.active_command_id.as_ref(), Some(active_id));
    let mut conflict = replay;
    conflict.config_json = serde_json::to_vec(&merged).unwrap();
    assert_eq!(
        rpc.update_subscription(conflict).await.unwrap_err().code,
        connectrpc::ErrorCode::Aborted
    );

    assert_eq!(
        h.management
            .store
            .pull_subscription_assignment("assigned-peer", active_id)
            .await
            .unwrap()
            .request,
        active.request,
    );
    h.management.cancel(active_id).await.unwrap();
    let next = until(async || {
        h.management
            .store
            .pull_subscription_assignments("assigned-peer", "", 1)
            .await
            .unwrap()
            .into_iter()
            .find(|a| a.request.key.command_id != *active_id)
    })
    .await;
    assert_eq!(next.subscription_id, key.item_id);
    assert_eq!(
        next.request.publication_scope,
        active.request.publication_scope
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&next.start.context_json).unwrap()["filters"],
        serde_json::json!(merged.filters),
    );
    assert!(
        h.management
            .store
            .pull_subscription_assignments("previous-peer", "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    let current_rev = rpc
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned()
        .revision;
    merged.enabled = false;
    rpc.update_subscription(update(&key, current_rev, &merged))
        .await
        .unwrap();
    h.management
        .cancel(&next.request.key.command_id)
        .await
        .unwrap();
    until(async || {
        rpc.get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .active_command_id
            .is_none()
            .then_some(())
    })
    .await;
    mac_owner.close().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
    drop((mac, nas, rpc));
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn offline_interval_preserves_the_active_and_next_assignment() {
    disconnected_pair(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh, isolated PostgreSQL database"]
async fn postgres_and_sqlite_preserve_the_active_and_next_assignment() {
    disconnected_pair(Some(std::env::var("TROVE_TEST_DATABASE_URL").unwrap())).await;
}
