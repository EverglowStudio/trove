#![cfg(unix)]
//! Product UDS admission and durable private state on the original Trove host.
use std::{path::Path, time::Duration};
use trove_host::{Config, TroveHost};
use trove_management::{account_private::GrantReceipt, api, rpc};
use weft_account_private::CAPABILITY_HEADER;
use weft_account_private::proto::weft::account_private::v1 as items;
use weft_core::{ErrorCode, client::Client, transport::Transport};

const WAIT: Duration = Duration::from_secs(30);

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn request(account_id: &str) -> items::PrivatePageRequest {
    items::PrivatePageRequest {
        scope: Some(items::PrivateScope {
            space: Some(items::PrivateSpace {
                app_id: "trove".into(),
                workspace_id: "accounts".into(),
                ..Default::default()
            })
            .into(),
            account_id: account_id.into(),
            ..Default::default()
        })
        .into(),
        binding: Some(items::PrivateBinding {
            provider: "fixture.private".into(),
            remote_id: "synthetic-account".into(),
            ..Default::default()
        })
        .into(),
        resources: vec!["credentials".into()],
        limit: 16,
        ..Default::default()
    }
}

fn private_rpc(
    client: &Client,
    grant: Option<&GrantReceipt>,
) -> items::AccountPrivateServiceClient<Transport> {
    let (transport, config) = client.connection().unwrap();
    let mut headers = config.default_headers().clone();
    if let Some(grant) = grant {
        let mut value =
            http::HeaderValue::from_str(&format!("{}:{}", grant.grant_id, grant.token)).unwrap();
        value.set_sensitive(true);
        headers.insert(CAPABILITY_HEADER, value);
    }
    items::AccountPrivateServiceClient::new(
        transport,
        config
            .with_default_headers(headers)
            .with_default_timeout(WAIT),
    )
}

async fn close(host: &TroveHost) {
    let automatic = host.browser_credential_states().unwrap();
    tokio::time::timeout(WAIT, host.close())
        .await
        .unwrap()
        .unwrap();
    let snapshot = automatic.borrow();
    assert!(snapshot.closed);
    assert!(snapshot.failure.is_none());
    assert!(snapshot.bindings.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_uds_requires_account_grant_and_retains_state_across_host_reopen() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("library");
    let host = TroveHost::initialize(config(&root)).await.unwrap();
    let endpoints = host.listen().unwrap();
    let management = rpc::connect(&endpoints.management).await.unwrap();
    let account_id = id();
    management
        .mutate(api::Mutation {
            command_id: id(),
            record: Some(api::Record {
                value: Some(api::record::Value::Account(
                    api::Account {
                        id: account_id.clone(),
                        provider: "fixture.private".into(),
                        remote_id: "synthetic-account".into(),
                        label: "Private contract".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let payload = br#"{"credentials":{"cookie":"synthetic-session"}}"#.to_vec();
    let write = api::CredentialWrite {
        account_id: account_id.clone(),
        context_json: payload.clone(),
        command_id: id(),
        ..Default::default()
    };
    let saved = management
        .put_credential(write.clone())
        .await
        .unwrap()
        .into_owned();
    assert!(saved.present);
    assert_eq!(saved.phase, api::CredentialPhase::Ready);
    assert_eq!(
        saved.sync.as_option().unwrap().state,
        api::CredentialSyncState::LocalOnly
    );
    // The original command receipt must not create another causal write.
    assert_eq!(
        management.put_credential(write).await.unwrap().into_owned(),
        saved
    );
    let status = management
        .credential_state(api::AccountKey {
            account_id: account_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let public = serde_json::to_string(&status).unwrap();
    assert!(!public.contains("synthetic-session"));
    assert_eq!(status, saved);
    let grant: GrantReceipt = serde_json::from_slice(
        &management
            .issue_private_grant(api::PrivateAccountInput {
                private_json: serde_json::to_vec(
                    &trove_management::account_private::GrantRequest {
                        account_id: account_id.clone(),
                        peer_id: "synthetic-peer".into(),
                    },
                )
                .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .private_json,
    )
    .unwrap();
    let platform = Client::unix(endpoints.platform.to_str().unwrap()).unwrap();
    let denied = private_rpc(&platform, None)
        .private_page(request(&account_id))
        .await
        .err()
        .unwrap();
    assert_eq!(denied.code, ErrorCode::PermissionDenied);
    let page = private_rpc(&platform, Some(&grant))
        .private_page(request(&account_id))
        .await
        .unwrap()
        .into_owned();
    let page: weft_account_private::PrivatePage = page.try_into().unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].state.candidates[0].payload, payload);
    let wrong = private_rpc(&platform, Some(&grant))
        .private_page(request(&id()))
        .await
        .err()
        .unwrap();
    assert_eq!(wrong.code, ErrorCode::PermissionDenied);
    let before_close = management
        .credential_state(api::AccountKey {
            account_id: account_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    // Unix transport has no remote cleanup ACK; the owned Host close below
    // separately proves that the server and its automatic session have joined.
    assert!(!platform.close().await);
    drop(management);
    close(&host).await;
    assert!(host.files().owner().lifetime().is_cancelled());
    drop(host);

    let host = TroveHost::open(config(&root)).await.unwrap();
    let endpoints = host.listen().unwrap();
    let management = rpc::connect(&endpoints.management).await.unwrap();
    let status = management
        .credential_state(api::AccountKey {
            account_id: account_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status, before_close);
    let platform = Client::unix(endpoints.platform.to_str().unwrap()).unwrap();
    let reopened = private_rpc(&platform, Some(&grant))
        .private_page(request(&account_id))
        .await
        .unwrap()
        .into_owned();
    let reopened: weft_account_private::PrivatePage = reopened.try_into().unwrap();
    assert!(reopened == page);
    management
        .revoke_private_grant(api::PrivateGrantKey {
            grant_id: grant.grant_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let denied = private_rpc(&platform, Some(&grant))
        .private_page(request(&account_id))
        .await
        .err()
        .unwrap();
    assert_eq!(denied.code, ErrorCode::PermissionDenied);
    assert!(!platform.close().await);
    drop(management);
    close(&host).await;
    assert!(host.files().owner().lifetime().is_cancelled());
}
