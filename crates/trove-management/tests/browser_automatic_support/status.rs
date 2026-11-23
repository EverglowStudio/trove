//! Display evidence comes from two real SQLite stores and the actual pipe/UDS.
use super::*;
use native::{
    CredentialDelivery as Delivery, CredentialHostState, CredentialPhase, CredentialSyncState,
};
use trove_management::account_private::GrantRequest;
use weft_storage::{
    lock_file_lifecycle,
    pairings::{PairingRecord, PairingRoute},
};

struct Peer {
    root: tempfile::TempDir,
    store: Store,
    local_grant: PrivateAuthorization,
    remote_grant: PrivateAuthorization,
    pair: PrivatePairBinding,
}

impl Peer {
    async fn open(fixture: &Fixture, binding: &BrowserWatchBindingRecord) -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let store = Store::open(&format!("sqlite:{}", root.path().join("peer.db").display()))
            .await
            .unwrap();
        weft_account_private::ensure_schema(store.connection())
            .await
            .unwrap();
        let account = fixture
            .management
            .store
            .get(api::Key {
                kind: "account".into(),
                id: binding.binding.account_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let Some(api::record::Value::Account(account)) = account.value else {
            panic!("account");
        };
        let identity = AccountBinding {
            provider: account.provider,
            remote_id: account.remote_id,
        };
        let scope = key(&binding.binding.account_id).scope;
        let remote_id = store.identity().await.unwrap();
        let tx = store.connection().begin().await.unwrap();
        lock_file_lifecycle(&tx).await.unwrap();
        private_ensure_scope_in(&tx, &scope, &identity, ScopeInitialization::Original)
            .await
            .unwrap();
        let grant = private_issue_grant_in(
            &tx,
            &PrivateGrantRequest {
                scope: scope.clone(),
                binding: identity.clone(),
                peer_id: fixture.platform.identity().await.unwrap(),
                resources: vec!["credentials".into()],
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let remote_grant = PrivateAuthorization {
            grant_id: grant.grant_id,
            token: grant.token,
        };
        let grant = fixture
            .management
            .store
            .issue_private_grant(GrantRequest {
                account_id: binding.binding.account_id.clone(),
                peer_id: remote_id.clone(),
            })
            .await
            .unwrap();
        let local_grant = PrivateAuthorization {
            grant_id: grant.grant_id,
            token: grant.token,
        };
        let pair_space = ItemSpaceKey {
            app_id: "library".into(),
            workspace_id: "status-contract".into(),
        };
        let pairing_id = id();
        fixture
            .platform
            .pairing_save(PairingRecord {
                id: pairing_id.clone(),
                app_id: pair_space.app_id.clone(),
                workspace_id: pair_space.workspace_id.clone(),
                base_url: "https://fixture.invalid".into(),
                trusted_cert_pem: String::new(),
                bearer_token: "synthetic-library-token".repeat(2),
                route: PairingRoute::Https,
                enabled: true,
            })
            .await
            .unwrap();
        let mut pair = PrivatePairBinding {
            binding_id: id(),
            pair_space,
            pairing_id,
            scope,
            binding: identity,
            expected_remote_node: remote_id,
            authorization: remote_grant.clone(),
            resources: vec!["credentials".into()],
            enabled: true,
            revision: 0,
        };
        let tx = fixture.platform.connection().begin().await.unwrap();
        lock_file_lifecycle(&tx).await.unwrap();
        pair.revision = private_pair_put_in(&tx, &pair).await.unwrap();
        tx.commit().await.unwrap();
        Self {
            root,
            store,
            local_grant,
            remote_grant,
            pair,
        }
    }

    async fn receive(&self, fixture: &Fixture) -> PrivateReceiveReceipt {
        let tx = fixture.platform.connection().begin().await.unwrap();
        lock_file_lifecycle(&tx).await.unwrap();
        let principal = private_authenticate_in(&tx, &self.local_grant)
            .await
            .unwrap();
        let page = private_page_in(&tx, &principal, None, 16).await.unwrap();
        tx.commit().await.unwrap();
        let tx = self.store.connection().begin().await.unwrap();
        lock_file_lifecycle(&tx).await.unwrap();
        let principal = private_authenticate_in(&tx, &self.remote_grant)
            .await
            .unwrap();
        let receipt = private_receive_in(&tx, &principal, &page).await.unwrap();
        tx.commit().await.unwrap();
        receipt
    }

    async fn ack(&self, fixture: &Fixture, receipt: &PrivateReceiveReceipt) -> Vec<AckOutcome> {
        let authorization = self.local_grant.clone();
        let receipt = receipt.clone();
        // Use the original actor's mutation notification, never an unrelated wake.
        fixture
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.unwrap();
                    lock_file_lifecycle(&tx).await.unwrap();
                    let principal = private_authenticate_in(&tx, &authorization).await.unwrap();
                    let result = private_ack_in(&tx, &principal, &receipt.acknowledgements)
                        .await
                        .unwrap();
                    tx.commit().await.unwrap();
                    Ok(result)
                })
            })
            .await
            .unwrap()
    }

    async fn denied(&self, fixture: &Fixture) {
        let pair = self.pair.clone();
        fixture
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.unwrap();
                    lock_file_lifecycle(&tx).await.unwrap();
                    private_pair_denied_in(&tx, &pair).await.unwrap();
                    tx.commit().await.unwrap();
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    async fn close(self) {
        self.store.close().await.unwrap();
        self.root.close().unwrap();
    }
}

async fn displayed(
    browser: &mut Browser,
    revision: &str,
    delivery: Delivery,
) -> native::CredentialStatusFrame {
    browser
        .displayed(|frame| {
            frame.host_state == CredentialHostState::Live
                && frame.bindings.len() == 1
                && frame.bindings[0].credential_revision == revision
                && frame.bindings[0].members.len() == 1
                && frame.bindings[0].members[0].delivery == delivery
        })
        .await
}

#[tokio::test]
async fn status_requires_current_store_ack_and_exposes_denied_without_authentication_claim() {
    let fixture = Fixture::open().await;
    let binding = fixture.bind("trove.alpha", 7).await;
    let peer = Peer::open(&fixture, &binding).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let watch = browser.watch().await;
    let capture = browser.next().await;
    browser.credentials(&capture, "status-first").await;
    saved(&session, 1, 1).await;
    let pending = displayed(&mut browser, "1", Delivery::Pending).await;
    let account = &pending.bindings[0];
    assert_eq!(account.account_id, binding.binding.account_id);
    assert_eq!(account.provider, "trove.alpha");
    assert_eq!(account.account_revision, "1");
    assert!(account.saved);
    assert_eq!(account.sync, CredentialSyncState::Pending);
    assert_eq!(account.members[0].current_phase, CredentialPhase::Ready);
    assert_eq!(account.members[0].confirmed_revision, None);
    let first = peer.receive(&fixture).await;
    assert_eq!(
        peer.ack(&fixture, &first).await,
        vec![AckOutcome::Confirmed]
    );
    let confirmed = displayed(&mut browser, "1", Delivery::Confirmed).await;
    assert_eq!(
        confirmed.bindings[0].members[0]
            .confirmed_revision
            .as_deref(),
        Some("1")
    );
    assert_eq!(
        confirmed.bindings[0].sync,
        CredentialSyncState::Synchronized
    );
    browser.change(&watch, 2, "dirty", "cookie_changed").await;
    let capture = browser.next().await;
    browser.credentials(&capture, "status-second").await;
    saved(&session, 2, 1).await;
    displayed(&mut browser, "2", Delivery::Pending).await;
    assert_eq!(
        peer.ack(&fixture, &first).await,
        vec![AckOutcome::Superseded]
    );
    browser.quiet().await;
    let latest = browser.status.last().unwrap();
    assert_eq!(latest.bindings[0].credential_revision, "2");
    assert_eq!(latest.bindings[0].members[0].delivery, Delivery::Pending);
    assert_eq!(latest.bindings[0].members[0].confirmed_revision, None);
    let second = peer.receive(&fixture).await;
    assert_eq!(
        peer.ack(&fixture, &second).await,
        vec![AckOutcome::Confirmed]
    );
    displayed(&mut browser, "2", Delivery::Confirmed).await;
    peer.denied(&fixture).await;
    let denied = displayed(&mut browser, "2", Delivery::Denied).await;
    assert_eq!(
        denied.bindings[0].sync,
        CredentialSyncState::PermissionDenied
    );
    assert_eq!(denied.bindings[0].members[0].confirmed_revision, None);
    assert_eq!(
        denied.bindings[0].site_authentication,
        native::CredentialAuthentication::Unverified
    );
    for frame in &browser.status {
        let json = serde_json::to_string(frame).unwrap();
        for forbidden in [
            "status-first",
            "status-second",
            "fixture-agent",
            "\"context\"",
            "\"materials\"",
            "\"token\"",
            "\"digest\"",
        ] {
            assert!(!json.contains(forbidden));
        }
    }
    let mut disabled = binding.binding.clone();
    disabled.enabled = false;
    let disabled = fixture
        .management
        .put_browser_watch_binding(disabled, binding.revision)
        .await
        .unwrap();
    let cancel = browser.next().await;
    assert_eq!(cancel["request_id"], watch["request_id"]);
    browser.cancelled(&cancel).await;
    let disabled_view = browser
        .displayed(|frame| {
            frame.bindings.first().is_some_and(|binding| {
                !binding.enabled
                    && binding.collection == native::CredentialCollectionState::Disabled
            })
        })
        .await;
    assert_eq!(
        disabled_view.bindings[0].binding_revision,
        disabled.revision.to_string()
    );
    assert!(disabled_view.bindings[0].saved);
    assert_eq!(disabled_view.bindings[0].credential_revision, "2");
    let mut enabled = disabled.binding;
    enabled.enabled = true;
    let enabled = fixture
        .management
        .put_browser_watch_binding(enabled, disabled.revision)
        .await
        .unwrap();
    let renewed = browser.watch().await;
    let capture = browser.next().await;
    browser.credentials(&capture, "status-second").await;
    saved(&session, 2, 1).await;
    let renewed_view = browser
        .displayed(|frame| {
            frame.bindings.first().is_some_and(|binding| {
                binding.enabled
                    && binding.binding_revision == enabled.revision.to_string()
                    && binding.collection == native::CredentialCollectionState::Saved
            })
        })
        .await;
    assert_eq!(renewed_view.bindings[0].credential_revision, "2");
    assert_eq!(
        renewed_view.bindings[0].site_authentication,
        native::CredentialAuthentication::Unverified
    );
    browser.stop_session(&session, &renewed).await;
    let closed = browser
        .displayed(|frame| frame.host_state == CredentialHostState::Closed)
        .await;
    assert!(closed.bindings.is_empty());
    assert!(closed.failure.is_none());
    browser.close().await;
    drop(session);
    peer.close().await;
    fixture.finish().await.close().unwrap();
}
