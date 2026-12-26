#![cfg(all(unix, feature = "nas"))]
//! Direct NAS source contracts. Real PG/TLS execution is owned by the central queue.
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "nas_management_auth_support/maintenance.rs"]
mod maintenance;
#[path = "nas_management_auth_support/operations.rs"]
mod operations;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "nas_management_auth_support/private_pull.rs"]
mod private_pull;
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

use connectrpc::RequestContext;
use std::{fs, os::unix::fs::PermissionsExt};
use support::*;
use transport::MANAGEMENT_HEADER;
use trove_management::{api::*, rpc as management_rpc};
use weft_core::{ErrorCode, client::Client, service::Owner};

#[tokio::test]
async fn optional_pull_uses_a_scoped_https_peer_and_an_independent_private_token() {
    let mut input = Input::new();
    input.enable();
    assert!(input.config.lan().unwrap().0.pull.is_none());
    let token = input.root.path().join("worker-token");
    let pair = input.root.path().join("mac-pair.json");
    write(&token, b"nas-worker-contract-only-0123456789abcdef\n");
    let mut peer = serde_json::json!({
        "workspace_id": WORKSPACE,
        "pairing_id": "reverse-files",
        "base_url": "https://127.0.0.1:19443",
        "trusted_cert_file": input.config.tls_cert_file,
        "token_file": input.config.token_file,
    });
    write(&pair, &serde_json::to_vec(&peer).unwrap());
    input.config.subscription_pull = Some(config::SubscriptionPull {
        mac_node_id: "mac-contract".into(),
        mac_pair_file: pair.clone(),
        token_file: token.clone(),
    });
    input.config.validate().unwrap();
    assert!(input.config.lan().unwrap().0.pull.is_some());
    peer["workspace_id"] = "other-workspace".into();
    fs::write(&pair, serde_json::to_vec(&peer).unwrap()).unwrap();
    assert!(input.config.lan().is_err());
    peer["workspace_id"] = WORKSPACE.into();
    fs::write(&pair, serde_json::to_vec(&peer).unwrap()).unwrap();
    fs::set_permissions(&token, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(input.config.lan().is_err());
    fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
    for value in [LIBRARY_TOKEN, MANAGEMENT_TOKEN] {
        fs::write(&token, format!("{value}\n")).unwrap();
        assert!(input.config.lan().is_err());
    }
}

#[test]
fn optional_management_file_is_private_bounded_and_independent() {
    let mut input = Input::new();
    assert!(input.config.management_token_file.is_none());
    assert!(
        input
            .config
            .lan()
            .unwrap()
            .0
            .management_authorizer
            .is_none()
    );
    input.enable();
    let path = input.config.management_token_file.as_ref().unwrap().clone();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    let original = fs::read(&path).unwrap();
    let (lan, control_authorize) = input.config.lan().unwrap();
    let authorize = lan.management_authorizer.unwrap();
    let mut headers = http::HeaderMap::new();
    headers.insert(MANAGEMENT_HEADER, MANAGEMENT_TOKEN.parse().unwrap());
    authorize(&RequestContext::new(headers.clone())).unwrap();
    // A management proof does not replace the original control bearer.
    assert_eq!(
        control_authorize(&RequestContext::new(headers.clone()))
            .unwrap_err()
            .code,
        ErrorCode::Unauthenticated
    );
    headers.insert(
        "authorization",
        format!("Bearer {LIBRARY_TOKEN}").parse().unwrap(),
    );
    control_authorize(&RequestContext::new(headers)).unwrap();
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o400
    );

    let mut config = input.config.clone();
    config.management_token_file = Some("relative-token".into());
    assert!(config.validate().is_err());
    config.management_token_file = Some(config.token_file.clone());
    assert!(config.validate().is_err());
    config.management_token_file = Some(input.root.path().join("missing"));
    assert!(config.lan().is_err());

    for (index, content) in [
        format!("{LIBRARY_TOKEN}\r\n").into_bytes(),
        b"short".to_vec(),
        vec![b'x'; 515],
        format!("{MANAGEMENT_TOKEN}\n\n").into_bytes(),
        format!("{MANAGEMENT_TOKEN} ").into_bytes(),
        vec![0xff; 40],
    ]
    .into_iter()
    .enumerate()
    {
        let bad = input.root.path().join(format!("invalid-{index}"));
        write(&bad, &content);
        config.management_token_file = Some(bad);
        let error = config
            .lan()
            .err()
            .expect("invalid management secret accepted");
        let diagnostic = format!("{error:?}");
        assert!(!diagnostic.contains(MANAGEMENT_TOKEN));
        assert!(!diagnostic.contains(LIBRARY_TOKEN));
    }
    let link = input.root.path().join("management-link");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    config.management_token_file = Some(link);
    assert!(config.lan().is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(input.config.lan().is_err());
}

#[test]
fn management_metadata_requires_one_exact_proof_and_a_direct_request() {
    let authorize = transport::management_authorizer(MANAGEMENT_TOKEN, LIBRARY_TOKEN).unwrap();
    let correct = http::HeaderValue::from_static(MANAGEMENT_TOKEN);
    let mut direct = http::HeaderMap::new();
    direct.insert(MANAGEMENT_HEADER, correct.clone());
    authorize(&RequestContext::new(direct)).unwrap();
    for values in [
        vec![],
        vec![http::HeaderValue::from_static(LIBRARY_TOKEN)],
        vec![http::HeaderValue::from_static(WRONG_TOKEN)],
        vec![http::HeaderValue::from_str(&format!("Bearer {MANAGEMENT_TOKEN}")).unwrap()],
        vec![correct.clone(), correct.clone()],
        vec![
            http::HeaderValue::from_str(&format!("{MANAGEMENT_TOKEN},{MANAGEMENT_TOKEN}")).unwrap(),
        ],
        vec![http::HeaderValue::from_bytes(&[0xff]).unwrap()],
    ] {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "authorization",
            format!("Bearer {LIBRARY_TOKEN}").parse().unwrap(),
        );
        for value in values {
            headers.append(MANAGEMENT_HEADER, value);
        }
        let error = authorize(&RequestContext::new(headers)).unwrap_err();
        assert_eq!(error.code, ErrorCode::PermissionDenied);
        assert!(!format!("{error:?}").contains(MANAGEMENT_TOKEN));
        assert!(!format!("{error:?}").contains(LIBRARY_TOKEN));
    }
    for forwarding in ["x-weft-remote", "x-weft-pair"] {
        let mut headers = http::HeaderMap::new();
        headers.insert(MANAGEMENT_HEADER, correct.clone());
        headers.insert(forwarding, http::HeaderValue::from_static(""));
        assert_eq!(
            authorize(&RequestContext::new(headers)).unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
}

async fn denied_media(client: &Client, proofs: &[&str], workspace: &str, code: ErrorCode) {
    let api = rpc(client, proofs);
    assert_eq!(
        api.list_media_imports(ListMediaImportsRequest {
            workspace_id: workspace.into(),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code,
        code
    );
    assert_eq!(
        api.request_media_import(RequestMediaImportRequest {
            workspace_id: workspace.into(),
            subscription: uuid::Uuid::now_v7().to_string(),
            ticket: "unissued".into(),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code,
        code
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a new empty isolated TROVE_TEST_DATABASE_URL_FILE; central PG/TLS queue only"]
async fn real_nas_tls_keeps_library_pair_and_management_authority_separate() {
    let mut input = Input::new();
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .expect("new empty isolated PostgreSQL URL file required")
        .into();
    let initialized = runtime::NasHost::initialize(input.config.clone())
        .await
        .unwrap();
    initialized.close().await.unwrap();
    drop(initialized);

    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    let library = input.client(&nas, LIBRARY_TOKEN);
    tokio::time::timeout(WAIT, library.item_state(space()))
        .await
        .unwrap()
        .unwrap();
    denied_media(
        &library,
        &[MANAGEMENT_TOKEN],
        WORKSPACE,
        ErrorCode::Unimplemented,
    )
    .await;
    let disabled = rpc(&library, &[MANAGEMENT_TOKEN]);
    assert_eq!(
        disabled
            .list_plugins(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unimplemented
    );
    management_rpc::connect(&nas.endpoints().unwrap().management_socket)
        .await
        .unwrap()
        .list_plugins(Empty::default())
        .await
        .unwrap();
    drop(disabled);
    library.close().await;
    close(&nas).await;
    drop(nas);

    input.enable();
    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    let library = input.client(&nas, LIBRARY_TOKEN);
    // Exercise a permitted workspace mutation through both transports. Global
    // accounts are checked separately, including with both proofs present.
    let mutation = Mutation {
        command_id: uuid::Uuid::now_v7().to_string(),
        record: Some(Record {
            value: Some(record::Value::SubscriptionProviderRoute(
                SubscriptionProviderRoute {
                    id: uuid::Uuid::now_v7().to_string(),
                    workspace_id: WORKSPACE.into(),
                    provider: "fixture".into(),
                    inherit: true,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    for proofs in [
        vec![],
        vec![LIBRARY_TOKEN],
        vec![WRONG_TOKEN],
        vec![MANAGEMENT_TOKEN, MANAGEMENT_TOKEN],
    ] {
        denied_media(&library, &proofs, WORKSPACE, ErrorCode::PermissionDenied).await;
        let denied = rpc(&library, &proofs);
        assert_eq!(
            denied
                .list_plugins(Empty::default())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            denied.mutate(mutation.clone()).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
    let incorrect_library = input.client(&nas, WRONG_TOKEN);
    assert_eq!(
        rpc(&incorrect_library, &[MANAGEMENT_TOKEN])
            .list_plugins(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unauthenticated
    );
    denied_media(
        &incorrect_library,
        &[MANAGEMENT_TOKEN],
        WORKSPACE,
        ErrorCode::Unauthenticated,
    )
    .await;
    incorrect_library.close().await;

    // Saving a real Library Pair does not install management metadata in its client.
    let local_owner = Owner::open(&format!(
        "sqlite:{}",
        input.root.path().join("paired.sqlite").display()
    ))
    .await
    .unwrap();
    local_owner
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "nas".into(),
            base_url: format!("https://{}", nas.endpoints().unwrap().listen),
            trusted_cert_pem: input.cert.clone(),
            bearer_token: LIBRARY_TOKEN.into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let local = Client::direct(local_owner.clone());
    let paired = local.via_pair("trove", WORKSPACE, "nas").await.unwrap();
    tokio::time::timeout(WAIT, paired.item_state(space()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rpc(&paired, &[])
            .list_plugins(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    // Even an explicit management proof cannot authorize remote/Pair forwarding.
    let forwarded_pair = library.via_pair("trove", WORKSPACE, "nas").await.unwrap();
    let forwarded_remote = library.via_remote("https://127.0.0.1:1").unwrap();
    for forwarded in [forwarded_pair, forwarded_remote] {
        assert_eq!(
            rpc(&forwarded, &[MANAGEMENT_TOKEN])
                .list_plugins(Empty::default())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        denied_media(
            &forwarded,
            &[MANAGEMENT_TOKEN],
            WORKSPACE,
            ErrorCode::PermissionDenied,
        )
        .await;
        forwarded.close().await;
    }

    denied_media(&paired, &[], WORKSPACE, ErrorCode::PermissionDenied).await;
    denied_media(
        &paired,
        &[MANAGEMENT_TOKEN],
        "other",
        ErrorCode::PermissionDenied,
    )
    .await;
    // This fixture has no configured video verifier or RSS consumer.
    denied_media(
        &paired,
        &[MANAGEMENT_TOKEN],
        WORKSPACE,
        ErrorCode::PermissionDenied,
    )
    .await;
    let authorized = rpc(&paired, &[MANAGEMENT_TOKEN]);
    assert!(
        authorized
            .list_plugins(Empty::default())
            .await
            .unwrap()
            .into_owned()
            .plugins
            .is_empty()
    );
    authorized.list_routes(Empty::default()).await.unwrap();
    // Remote Management retains the current local-administrator boundary.
    assert_eq!(
        authorized
            .get_browser_watch_live_status(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        authorized
            .issue_private_grant(PrivateAccountInput::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    // The separate AccountPrivate service still needs its durable account grant.
    let (private_transport, private_config) = paired.connection().unwrap();
    let mut proof = http::HeaderValue::from_static(MANAGEMENT_TOKEN);
    proof.set_sensitive(true);
    let private =
        weft_account_private::proto::weft::account_private::v1::AccountPrivateServiceClient::new(
            private_transport,
            private_config
                .with_default_header(MANAGEMENT_HEADER, proof)
                .with_default_timeout(WAIT),
        );
    assert_eq!(
        private
            .private_page(
                weft_account_private::proto::weft::account_private::v1::PrivatePageRequest::default(
                )
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    drop(private);
    assert_eq!(
        authorized
            .mutate(support::mutation())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let first = authorized
        .mutate(mutation.clone())
        .await
        .unwrap()
        .into_owned();
    assert!(!first.duplicate, "a denied mutation reached Management");
    let local_rpc = management_rpc::connect(&nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    assert_eq!(
        local_rpc
            .list_media_imports(ListMediaImportsRequest {
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    local_rpc
        .get_browser_watch_live_status(Empty::default())
        .await
        .unwrap();
    let replay = local_rpc
        .mutate(mutation.clone())
        .await
        .unwrap()
        .into_owned();
    assert!(replay.duplicate);
    assert_eq!(replay.sequence, first.sequence);
    assert_eq!(replay.record, first.record);
    // Cloning config for Management must not grant authority to the borrowed Pair.
    assert_eq!(
        rpc(&paired, &[])
            .list_plugins(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let endpoint_json = serde_json::to_string(&nas.endpoints().unwrap()).unwrap();
    let response_json = serde_json::to_string(&first).unwrap();
    for text in [&endpoint_json, &response_json] {
        assert!(!text.contains(MANAGEMENT_TOKEN));
        assert!(!text.contains(LIBRARY_TOKEN));
    }
    drop((authorized, local_rpc));
    paired.close().await;
    local.close().await;
    local_owner.close().await.unwrap();
    library.close().await;
    close(&nas).await;
    drop(nas);

    // Removing the optional capability on reopen unregisters remote Management.
    input.config.management_token_file = None;
    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    let library = input.client(&nas, LIBRARY_TOKEN);
    assert_eq!(
        rpc(&library, &[MANAGEMENT_TOKEN])
            .list_plugins(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unimplemented
    );
    let local_rpc = management_rpc::connect(&nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    assert!(
        local_rpc
            .mutate(mutation)
            .await
            .unwrap()
            .into_owned()
            .duplicate
    );
    drop(local_rpc);
    library.close().await;
    close(&nas).await;
}
