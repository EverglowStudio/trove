#![cfg(all(unix, feature = "nas"))]
//! A product NAS source, real account grants and a fresh local PostgreSQL fixture.
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "../src/bin/trove-nas/runtime.rs"]
pub mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "nas_management_auth_support/mod.rs"]
mod support;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

use std::{fs, net::SocketAddr, os::unix::fs::PermissionsExt};
use support::{Input, LIBRARY_TOKEN, MANAGEMENT_TOKEN, WAIT, WORKSPACE, close, rpc, space, write};
use trove_management::{
    account_private::{GrantReceipt, GrantRequest},
    api, rpc as management,
};
use weft_account_private::{
    AccountBinding, AccountPrivateScope, AckOutcome, PrivateAck, PrivateAuthorization,
    PrivateClient, PrivateCursor, PrivatePairBinding, private_progress,
};
use weft_core::{
    ErrorCode, client::Client, files::FileClient, items::ItemSpaceKey, peer::PeerScope,
};

const ISSUER_TOKEN: &str = "account-issuer-contract-only-0123456789abcdef";
const WORKER_TOKEN: &str = "worker-contract-only-0123456789abcdef";
const PAYLOAD: &[u8] = br#"{"credentials":{"cookie":"issuer-test"}}"#;

fn configure(input: &mut Input, listen: SocketAddr, grant_ids: &[&str]) {
    input.config.account_pull_issuer = Some(serde_json::from_value(serde_json::json!({
        "listen": listen, "token_file": input.root.path().join("issuer-token"), "grant_ids": grant_ids,
    })).unwrap());
}

#[tokio::test]
async fn issuer_token_is_private_and_distinct_from_all_three_other_tokens() {
    let mut input = Input::new();
    input.enable();
    let root = input.root.path();
    let worker = root.join("worker-token");
    let pair = root.join("mac-pair.json");
    write(&worker, WORKER_TOKEN.as_bytes());
    write(&pair, &serde_json::to_vec(&serde_json::json!({
        "workspace_id": WORKSPACE, "pairing_id": "test-files", "base_url": "https://127.0.0.1:1",
        "trusted_cert_file": input.config.tls_cert_file, "token_file": input.config.token_file,
    })).unwrap());
    input.config.subscription_pull = Some(config::SubscriptionPull {
        mac_node_id: "fixture-source".into(),
        mac_pair_file: pair,
        token_file: worker,
    });
    let token_file = root.join("issuer-token");
    configure(&mut input, "127.0.0.1:0".parse().unwrap(), &[]);
    input.config.validate().unwrap();
    assert!(input.config.lan().is_err());
    write(&token_file, b"short");
    for value in ["short", LIBRARY_TOKEN, MANAGEMENT_TOKEN, WORKER_TOKEN] {
        fs::write(&token_file, format!("{value}\r\n")).unwrap();
        assert!(input.config.lan().is_err());
    }
    fs::write(&token_file, format!("{ISSUER_TOKEN}\n")).unwrap();
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(input.config.lan().is_err());
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(input.config.lan().unwrap().0.account_pull_issuer.is_some());
}

async fn grant(admin: &management::UnixClient, account: &str, peer: &str) -> GrantReceipt {
    let request = GrantRequest {
        account_id: account.into(),
        peer_id: peer.into(),
    };
    let issued = admin
        .issue_private_grant(api::PrivateAccountInput {
            private_json: serde_json::to_vec(&request).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    serde_json::from_slice(&issued.private_json).unwrap()
}

fn binding(account: &api::Account, grant: &GrantReceipt) -> PrivatePairBinding {
    // PrivateClient uses Identify and the capability directly. Nothing is paired or persisted.
    PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: space(),
        pairing_id: "test".into(),
        scope: AccountPrivateScope {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "accounts".into(),
            },
            account_id: account.id.clone(),
        },
        binding: AccountBinding {
            provider: account.provider.clone(),
            remote_id: account.remote_id.clone(),
        },
        expected_remote_node: grant.audience.clone(),
        authorization: PrivateAuthorization {
            grant_id: grant.grant_id.clone(),
            token: grant.token.clone(),
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 1,
    }
}

async fn file_get(client: &Client, origin: &str, path: &str) -> (http::StatusCode, bytes::Bytes) {
    use connectrpc::client::ClientTransport;
    use http_body_util::{BodyExt, Empty};
    let (transport, config) = client.connection().unwrap();
    let mut req = http::Request::get(format!("{origin}{path}"));
    for (key, value) in config.default_headers() {
        req = req.header(key, value);
    }
    let body = Empty::<bytes::Bytes>::new()
        .map_err(|never| match never {})
        .boxed();
    let res = tokio::time::timeout(WAIT, transport.send(req.body(body).unwrap()))
        .await
        .unwrap()
        .unwrap();
    (
        res.status(),
        res.into_body().collect().await.unwrap().to_bytes(),
    )
}

async fn check_services(input: &Input, nas: &runtime::NasHost, issuer: &Client, origin: &str) {
    let scope = || PeerScope {
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
    };
    let identity = issuer.peer_identity(scope()).await.unwrap();
    assert_eq!(identity.node_id, nas.owner().identity());
    assert!(!identity.service_generation.is_empty());
    assert_eq!(
        issuer
            .peer_identity(PeerScope {
                workspace_id: "other".into(),
                ..scope()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    for token in [
        LIBRARY_TOKEN,
        MANAGEMENT_TOKEN,
        WORKER_TOKEN,
        support::WRONG_TOKEN,
    ] {
        let other = Client::peer(origin, &input.cert, token).unwrap();
        assert_eq!(
            other.peer_identity(scope()).await.unwrap_err().code,
            ErrorCode::Unauthenticated
        );
        other.close().await;
    }
    let wrong_library = input.client(nas, ISSUER_TOKEN);
    assert_eq!(
        wrong_library.item_state(space()).await.unwrap_err().code,
        ErrorCode::Unauthenticated
    );
    wrong_library.close().await;
    assert_eq!(
        issuer.item_state(space()).await.unwrap_err().code,
        ErrorCode::Unimplemented
    );
    assert_eq!(
        issuer.item_pair(Default::default()).await.unwrap_err().code,
        ErrorCode::Unimplemented
    );
    assert_eq!(
        rpc(issuer, &[MANAGEMENT_TOKEN])
            .list_plugins(api::Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unimplemented
    );

    let library = input.client(nas, LIBRARY_TOKEN);
    library.item_state(space()).await.unwrap();
    rpc(&library, &[MANAGEMENT_TOKEN])
        .list_plugins(api::Empty::default())
        .await
        .unwrap();
    let file = input.root.path().join("public-test-file");
    write(&file, b"test file served by the original listener");
    let manifest = nas
        .owner()
        .files()
        .unwrap()
        .import_file(&file)
        .await
        .unwrap();
    let (transport, config) = library.connection().unwrap();
    let ticket = FileClient::new(transport, config)
        .open_read(&manifest.hash, 60)
        .await
        .unwrap();
    let normal = format!("https://{}", nas.endpoints().unwrap().listen);
    let (code, body) = file_get(&library, &normal, &ticket.path).await;
    assert_eq!(code, http::StatusCode::OK);
    assert_eq!(&body[..], fs::read(file).unwrap());
    let (code, body) = file_get(issuer, origin, &ticket.path).await;
    assert_eq!(code, http::StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
        "unimplemented"
    );
    library.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a new empty isolated TROVE_TEST_DATABASE_URL_FILE"]
async fn real_tls_issuer_limits_grants_checks_each_rpc_and_restores_the_original_host() {
    let mut input = Input::new();
    input.enable();
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .unwrap()
        .into();
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = occupied.local_addr().unwrap();
    let origin = format!("https://{addr}");
    configure(&mut input, addr, &[]);
    let initialized = runtime::NasHost::initialize(input.config.clone())
        .await
        .unwrap();
    let source = initialized.owner().identity().to_owned();
    initialized.close().await.unwrap();
    drop(initialized);
    write(
        &input.root.path().join("issuer-token"),
        ISSUER_TOKEN.as_bytes(),
    );
    // A failed bind must release the role root and database for the next open.
    let failure = runtime::NasHost::open(input.config.clone())
        .await
        .err()
        .unwrap();
    assert!(matches!(
        failure,
        host_support::Error::Io {
            kind: std::io::ErrorKind::AddrInUse,
            ..
        }
    ));
    drop(occupied);

    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    let admin = management::connect(nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    let mutation = support::mutation();
    let Some(api::record::Value::Account(account)) =
        mutation.record.as_option().unwrap().value.clone()
    else {
        panic!("account fixture required")
    };
    admin.mutate(mutation).await.unwrap();
    admin
        .put_credential(api::CredentialWrite {
            account_id: account.id.clone(),
            command_id: uuid::Uuid::now_v7().to_string(),
            context_json: PAYLOAD.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let allowed = grant(&admin, &account.id, "allowed-target").await;
    let unlisted = grant(&admin, &account.id, "other-target").await;
    drop(admin);
    let issuer = Client::peer(&origin, &input.cert, ISSUER_TOKEN).unwrap();
    let denied = PrivateClient::connect(&issuer, binding(&account, &allowed))
        .await
        .unwrap();
    assert_eq!(
        denied.page(None, 1).await.err().unwrap().code,
        ErrorCode::PermissionDenied
    );
    drop(denied);
    issuer.close().await;
    close(&nas).await;
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());

    configure(&mut input, addr, &[&allowed.grant_id]);
    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    let issuer = Client::peer(&origin, &input.cert, ISSUER_TOKEN).unwrap();
    check_services(&input, &nas, &issuer, &origin).await;
    let private = PrivateClient::connect(&issuer, binding(&account, &allowed))
        .await
        .unwrap();
    let page = private.page(None, 1).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    let entry = &page.entries[0];
    assert_eq!(entry.state.candidates[0].payload, PAYLOAD);
    let ack = PrivateAck {
        key: entry.state.key.clone(),
        cursor: PrivateCursor {
            epoch: page.through.epoch.clone(),
            position: entry.position,
        },
        digest: entry.digest.clone(),
    };
    let unlisted_client = PrivateClient::connect(&issuer, binding(&account, &unlisted))
        .await
        .unwrap();
    assert_eq!(
        unlisted_client.page(None, 1).await.err().unwrap().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        unlisted_client
            .acknowledge(vec![ack.clone()])
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let mut wrong_token = binding(&account, &allowed);
    wrong_token.authorization.token = unlisted.token.clone();
    let mut wrong_binding = binding(&account, &allowed);
    wrong_binding.binding.remote_id.push_str("-other");
    let mut wrong_resource = binding(&account, &allowed);
    wrong_resource.resources = vec!["other".into()];
    for invalid in [wrong_token, wrong_binding, wrong_resource] {
        let denied = PrivateClient::connect(&issuer, invalid).await.unwrap();
        assert_eq!(
            denied.page(None, 1).await.err().unwrap().code,
            ErrorCode::PermissionDenied
        );
    }
    assert_eq!(
        private.receive(page).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        private.acknowledge(vec![ack.clone()]).await.unwrap(),
        [AckOutcome::Confirmed]
    );
    let progress = private_progress(&nas.owner(), ack.key.clone())
        .await
        .unwrap();
    let recorded = progress
        .iter()
        .find(|row| row.peer_id == "allowed-target")
        .unwrap();
    assert_eq!(recorded.acknowledged.as_ref(), Some(&ack.cursor));
    assert_eq!(recorded.acknowledged_digest.as_ref(), Some(&ack.digest));
    assert!(
        progress
            .iter()
            .filter(|row| row.peer_id == "other-target")
            .all(|row| row.acknowledged.is_none())
    );
    let admin = management::connect(nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    admin
        .revoke_private_grant(api::PrivateGrantKey {
            grant_id: allowed.grant_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        private.page(None, 1).await.err().unwrap().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        private.acknowledge(vec![ack]).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    drop((private, unlisted_client, admin));
    issuer.close().await;
    close(&nas).await;

    input.config.account_pull_issuer = None;
    fs::remove_file(input.root.path().join("issuer-token")).unwrap();
    let restored = runtime::NasHost::open(input.config.clone()).await.unwrap();
    assert_eq!(restored.owner().identity(), source);
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    let library = input.client(&restored, LIBRARY_TOKEN);
    library.item_state(space()).await.unwrap();
    let original = PrivateClient::connect(&library, binding(&account, &unlisted))
        .await
        .unwrap();
    assert_eq!(
        original.page(None, 1).await.unwrap().entries[0]
            .state
            .candidates[0]
            .payload,
        PAYLOAD
    );
    rpc(&library, &[MANAGEMENT_TOKEN])
        .list_plugins(api::Empty::default())
        .await
        .unwrap();
    drop(original);
    library.close().await;
    close(&restored).await;
}
