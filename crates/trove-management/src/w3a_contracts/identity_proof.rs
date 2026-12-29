use super::*;

#[tokio::test(start_paused = true)]
async fn subscription_proof_matches_confirmed_inventory_login() {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let account = host.create_account(PROVIDER, "local-login", "First").await;
    let cookie = "sid=confirmed";
    let status = host
        .management
        .store
        .put_credential(
            &account.to_string(),
            0,
            serde_json::to_vec(
                &json!({"version":1, "credentials":{"kind":"session","cookie":cookie}}),
            )
            .unwrap(),
            &id(),
        )
        .await
        .unwrap();
    let mut state = MockState::new(PROVIDER, ARTIFACT, true);
    state.whoami_by_cookie.insert(
        cookie.into(),
        p::AccountIdentity {
            remote_account: typed_ref("account", "actual-login"),
            display_name: None,
            handle: None,
        },
    );
    host.attach_provider(Arc::new(Mutex::new(state)), None)
        .await;
    host.inventory(Action::ConfirmInventoryIdentity {
        account_id: account,
        route: direct_route(),
        expected_account_revision: host.get_account(account).await.1,
        expected_credential_revision: status.revision,
        expected_remote_id: "actual-login".into(),
    })
    .await
    .unwrap();
    let store = &host.management.store;
    let (inventory, snapshot) = store.inventory_account(account).await.unwrap();
    assert_eq!(inventory.remote_id, "actual-login");
    assert_eq!(host.get_account(account).await.0.remote_id, "local-login");

    let item = host
        .library()
        .catalog()
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                source_provider: PROVIDER.into(),
                kind: SubscriptionKind::PublicIdentity,
                external_id: ExternalId {
                    namespace: format!("{PROVIDER}:creator"),
                    value: "creator/confirmed".into(),
                },
                title: "Confirmed".into(),
                config: host
                    .build_rule(account, ReconciliationMode::Conservative, None, None)
                    .subscription,
            },
        )
        .await
        .unwrap();
    store
        .observe_subscription(SPACE, &item, store.now_ms())
        .await
        .unwrap();
    let run = store
        .admit_subscription(
            SPACE,
            &item,
            ARTIFACT,
            None,
            Some(&mock_target_caps()),
            store.now_ms(),
        )
        .await
        .unwrap()
        .unwrap();
    store
        .attempt_credentials(
            &account.to_string(),
            PROVIDER,
            Some(&run.command_id),
            &std::sync::OnceLock::new(),
        )
        .await
        .unwrap();
    let proof = store
        .read_subscription_ext(SPACE, PROVIDER, &item.item_id)
        .await
        .unwrap()
        .unwrap()
        .active_run_proof
        .unwrap();
    assert_eq!(proof.command_id, run.command_id);
    assert_eq!(proof.account_id, inventory.id);
    assert_eq!(proof.credential_revision, snapshot.credential_revision);
    assert_eq!(proof.remote_account_key, inventory.remote_id);
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}
