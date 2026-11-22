#![cfg(unix)]
//! Real Management, registry, SQLite CAS, route and weft-ingest contracts. Synthetic material only.
#[path = "browser_rule_support/provider.rs"]
mod provider;
mod support;
use serde_json::{Value, json};
use std::time::Duration;
use support::{Harness, id, mutation, start};
use trove_browser_contract::rules::Declaration;
use trove_management::{Error, api::*, rpc};
use weft_plugin_sdk::{CancellationToken, Server};

const PROVIDER: &str = "trove.declarative-fixture";
const ORIGIN: &str = "https://declarative.example";
const ARTIFACT: &str = "declarative-fixture-v1";

#[test]
#[ignore = "only the existing Harness provider subprocess entrypoint"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(support::Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

fn declaration() -> Declaration {
    Declaration::parse(&serde_json::to_vec(&json!({
        "version":1,"provider":PROVIDER,
        "collection":{
            "page_scopes":[{"origin":ORIGIN,"include_subdomains":false}],
            "collector":{"capability":"cookies_v1","parameters":{"root":"declarative.example","names":["sid"]}},
            "fields":[
                {"id":"cookie","source":{"kind":"cookie_header"},"required":true,
                    "validation":{"kind":"cookie","required":["sid"],"allowed":["sid"],"token_values":false}},
                {"id":"user_agent","source":{"kind":"user_agent"},"required":true,
                    "validation":{"kind":"header","max_bytes":1024}}
            ]
        },
        "context":{
            "initial":{"version":1},"guards":[{"kind":"equals","path":["version"],"value":1}],
            "replace":[{"path":["credentials"],"if_absent":false,"value":{"kind":"object","fields":{
                "kind":{"kind":"constant","value":"session"},
                "cookie":{"kind":"field","id":"cookie"},
                "user_agent":{"kind":"field","id":"user_agent"}
            }}}]
        }
    })).unwrap()).unwrap()
}

async fn account(h: &Harness, provider: &str) -> Account {
    let account = Account {
        id: id(),
        provider: provider.into(),
        remote_id: id(),
        label: "Explicit fixture".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    account
}

fn refresh(
    account: &Account,
    binding: &BrowserCredentialBinding,
    declaration: &Declaration,
    artifact: &str,
) -> RefreshBrowserCredentialRequest {
    let now = trove_browser_contract::unix_ms().unwrap();
    RefreshBrowserCredentialRequest {
        account_id: account.id.clone(),
        expected_node_id: binding.node_id.clone(),
        expected_account_revision: binding.account_revision,
        expected_credential_revision: binding.credential.revision,
        refresh_json: serde_json::to_vec(&json!({
            "version":1,"request_id":id(),"session_id":id(),"provider":account.provider,
            "rule_ref":declaration.rule_ref(artifact).unwrap(),"origin":ORIGIN,
            "captured_at_ms":now,"expires_at_ms":now+60_000,
            "materials":[
                {"id":"cookie","value":{"kind":"text","value":"sid=synthetic"}},
                {"id":"user_agent","value":{"kind":"text","value":"fixture-agent"}}
            ]
        }))
        .unwrap(),
        ..Default::default()
    }
}

fn edit(
    request: &RefreshBrowserCredentialRequest,
    change: impl FnOnce(&mut Value),
) -> RefreshBrowserCredentialRequest {
    let mut request = request.clone();
    let mut value = serde_json::from_slice(&request.refresh_json).unwrap();
    change(&mut value);
    request.refresh_json = serde_json::to_vec(&value).unwrap();
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_json_provider_account_cas_flows_into_original_start_and_preserves_settings() {
    let h = Harness::open().await;
    let account = account(&h, PROVIDER).await;
    assert!(matches!(
        h.management.prepare_browser_credential(&account.id).await,
        Err(Error::NotFound)
    ));
    let declaration = declaration();
    let server = provider::Registered::start(
        &h.management,
        h.root.path(),
        PROVIDER,
        ARTIFACT,
        Some(declaration.clone()),
    )
    .await;
    let context = json!({"version":1,"credentials":{"kind":"session","cookie":"old"},
        "filters":{"keep":true},"rules":{"keep":"signing"},"drm":{"keep":"authorized-config"},"request_interval_ms":1234});
    h.management
        .store
        .put_credential(
            &account.id,
            0,
            serde_json::to_vec(&context).unwrap(),
            &::uuid::Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    let prepared = h
        .cli(&["credential", "prepare-browser", &account.id], &[])
        .await;
    assert!(prepared.status.success());
    assert!(prepared.stderr.is_empty());
    let binding: BrowserCredentialBinding = serde_json::from_slice(&prepared.stdout).unwrap();
    assert_eq!(
        binding.rule.declaration_digest,
        declaration.rule_ref(ARTIFACT).unwrap().declaration_digest
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&binding.collection_json).unwrap(),
        serde_json::to_value(&declaration.collection).unwrap()
    );
    let input = refresh(&account, &binding, &declaration, ARTIFACT);
    let client = rpc::connect(&h.socket).await.unwrap();
    let saved = client
        .refresh_browser_credential(input.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!((saved.present, saved.revision), (true, 2));
    let stale = client.refresh_browser_credential(input).await.unwrap_err();
    assert_eq!(stale.code, connectrpc::ErrorCode::Aborted);
    let source = Source {
        id: id(),
        workspace_id: "declarative-contract".into(),
        provider: PROVIDER.into(),
        remote_id: "selected-root".into(),
        label: "Selected fixture".into(),
        entry_name: "selected-root".into(),
        enabled: true,
        execution_node_id: binding.node_id.clone(),
        ..Default::default()
    };
    client.mutate(mutation(source.clone())).await.unwrap();
    let command_id = id();
    client
        .submit_job(Submit {
            start: Some(false),
            command_id: command_id.clone(),
            source_id: source.id,
            artifact: ARTIFACT.into(),
            max_file_bytes: 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let execution = h
        .management
        .start(Start {
            account_id: Some(account.id.clone()),
            anonymous: false,
            ..start(&command_id)
        })
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), execution.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.state, "completed");
    assert_eq!(result.published_files, 1);
    assert_eq!(result.published_bytes, provider::CONTENT.len() as u64);
    let targets = h
        .ingest
        .jobs()
        .targets(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id,
            },
            "",
            2,
        )
        .await
        .unwrap();
    assert_eq!(targets.len(), 1);
    let hash = &targets[0]
        .intent
        .as_ref()
        .unwrap()
        .file
        .as_ref()
        .unwrap()
        .hash;
    assert_eq!(
        tokio::fs::read(h.files.ready_path(hash).await.unwrap())
            .await
            .unwrap(),
        provider::CONTENT
    );
    let contexts = server.contexts.lock().unwrap().clone();
    assert!(!contexts.is_empty());
    let mut expected = context;
    expected["credentials"] =
        json!({"kind":"session","cookie":"sid=synthetic","user_agent":"fixture-agent"});
    let route: weft_core::routes::RouteLease =
        serde_json::from_value(contexts[0]["route"].clone()).unwrap();
    route.validate().unwrap();
    assert_eq!(route.plugin_id, PROVIDER);
    assert_eq!(route.endpoint, weft_core::routes::RouteEndpoint::Direct);
    expected["route"] = serde_json::to_value(route).unwrap();
    assert!(contexts.iter().all(|context| context == &expected));
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    let visible = serde_json::to_string(&(binding, saved, result)).unwrap();
    assert!(!visible.contains("sid=synthetic"));
    assert!(!visible.contains("fixture-agent"));
    h.management.remove_plugin(PROVIDER).await.unwrap();
    server.close().await;
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_mismatched_withdrawn_rules_and_bad_material_never_advance_cas() {
    let h = Harness::open().await;
    let account = account(&h, PROVIDER).await;
    let declaration = declaration();
    let server = provider::Registered::start(
        &h.management,
        h.root.path(),
        PROVIDER,
        ARTIFACT,
        Some(declaration.clone()),
    )
    .await;
    let binding = h
        .management
        .prepare_browser_credential(&account.id)
        .await
        .unwrap();
    let original = refresh(&account, &binding, &declaration, ARTIFACT);
    let cases = [
        edit(&original, |v| {
            v["rule_ref"]["artifact"] = json!("other-artifact")
        }),
        edit(&original, |v| {
            v["rule_ref"]["declaration_digest"] = json!("a".repeat(64))
        }),
        edit(&original, |v| {
            v["rule_ref"]["provider"] = json!("trove.other")
        }),
        edit(&original, |v| v["origin"] = json!("https://other.invalid")),
        edit(&original, |v| v["materials"][0]["id"] = json!("route")),
        edit(&original, |v| {
            let duplicate = v["materials"][0].clone();
            v["materials"].as_array_mut().unwrap().push(duplicate);
        }),
        edit(&original, |v| {
            v["materials"][0]["value"] = json!({"kind":"text","value":{"route":"direct"}})
        }),
        edit(&original, |v| {
            v["materials"][1]["value"]["value"] = json!("invalid\r\nheader")
        }),
        edit(&original, |v| {
            v["expires_at_ms"] = json!(v["captured_at_ms"].as_u64().unwrap() - 1)
        }),
        edit(&original, |v| v["materials"] = json!([])),
    ];
    for input in cases {
        let error = h
            .management
            .refresh_browser_credential(input)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Conflict | Error::BrowserCredential(_) | Error::Invalid(_)
        ));
        assert!(!format!("{error:?}").contains("sid=synthetic"));
        assert_eq!(
            h.management
                .store
                .credential_state(&account.id)
                .await
                .unwrap()
                .revision,
            0
        );
    }
    h.management.remove_plugin(PROVIDER).await.unwrap();
    server.close().await;
    assert!(matches!(
        h.management
            .refresh_browser_credential(original.clone())
            .await,
        Err(Error::NotFound)
    ));
    let mut changed = declaration.clone();
    changed
        .context
        .initial
        .insert("setting".into(), json!("changed"));
    let replacement = provider::Registered::start(
        &h.management,
        h.root.path(),
        PROVIDER,
        ARTIFACT,
        Some(changed),
    )
    .await;
    assert!(matches!(
        h.management
            .refresh_browser_credential(original.clone())
            .await,
        Err(Error::Conflict)
    ));
    h.management.remove_plugin(PROVIDER).await.unwrap();
    replacement.close().await;
    let replacement = provider::Registered::start(
        &h.management,
        h.root.path(),
        PROVIDER,
        "new-artifact",
        Some(declaration),
    )
    .await;
    assert!(matches!(
        h.management.refresh_browser_credential(original).await,
        Err(Error::Conflict)
    ));
    h.management.remove_plugin(PROVIDER).await.unwrap();
    replacement.close().await;
    let undeclared =
        provider::Registered::start(&h.management, h.root.path(), PROVIDER, ARTIFACT, None).await;
    assert!(
        h.management
            .prepare_browser_credential(&account.id)
            .await
            .is_err()
    );
    assert_eq!(
        h.management
            .store
            .credential_state(&account.id)
            .await
            .unwrap()
            .revision,
        0
    );
    h.management.remove_plugin(PROVIDER).await.unwrap();
    undeclared.close().await;
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_waits_for_the_admitted_rule_and_original_metadata_cas() {
    let h = Harness::open().await;
    let account = account(&h, PROVIDER).await;
    let declaration = declaration();
    let server = provider::Registered::start(
        &h.management,
        h.root.path(),
        PROVIDER,
        ARTIFACT,
        Some(declaration.clone()),
    )
    .await;
    let binding = h
        .management
        .prepare_browser_credential(&account.id)
        .await
        .unwrap();
    let input = refresh(&account, &binding, &declaration, ARTIFACT);
    let tx = support::lock_metadata(&h.platform).await;
    // Poll in order on this task: registration is initially uncontended, so
    // refresh holds it when it first waits for the deliberately locked Store.
    let mut writer = Box::pin(h.management.refresh_browser_credential(input));
    assert!(futures::poll!(&mut writer).is_pending());
    let mut remover = Box::pin(h.management.remove_plugin(PROVIDER));
    assert!(futures::poll!(&mut remover).is_pending());
    tx.commit().await.unwrap();
    let (saved, removed) = tokio::time::timeout(Duration::from_secs(5), async {
        futures::join!(writer, remover)
    })
    .await
    .unwrap();
    assert_eq!(saved.unwrap().revision, 1);
    removed.unwrap();
    assert!(matches!(
        h.management.prepare_browser_credential(&account.id).await,
        Err(Error::NotFound)
    ));
    server.close().await;
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registration_validates_provider_artifact_and_route_before_host_start() {
    use weft_plugin_host::Registration;
    let h = Harness::open().await;
    let before = h.management.plugins().await;
    let mut wrong_provider = declaration();
    wrong_provider.provider = "trove.other".into();
    assert!(matches!(
        h.management
            .register(
                Registration::executable(PROVIDER, ARTIFACT, "/not-a-plugin"),
                Some(wrong_provider),
            )
            .await,
        Err(Error::Conflict)
    ));
    let mut route = declaration();
    route
        .context
        .initial
        .insert("route".into(), json!({"kind":"direct"}));
    for (rule, artifact) in [(route, ARTIFACT), (declaration(), "")] {
        assert!(matches!(
            h.management
                .register(
                    Registration::executable(PROVIDER, artifact, "/not-a-plugin"),
                    Some(rule),
                )
                .await,
            Err(Error::BrowserCredential(_))
        ));
    }
    assert_eq!(h.management.plugins().await, before);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expiry_is_rechecked_after_waiting_for_the_original_metadata_lock() {
    let h = Harness::open().await;
    let account = account(&h, PROVIDER).await;
    let declaration = declaration();
    let server = provider::Registered::start(
        &h.management,
        h.root.path(),
        PROVIDER,
        ARTIFACT,
        Some(declaration.clone()),
    )
    .await;
    let binding = h
        .management
        .prepare_browser_credential(&account.id)
        .await
        .unwrap();
    let tx = support::lock_metadata(&h.platform).await;
    let input = refresh(&account, &binding, &declaration, ARTIFACT);
    let now = trove_browser_contract::unix_ms().unwrap();
    let expires = now + 250;
    let input = edit(&input, |v| {
        v["captured_at_ms"] = json!(now);
        v["expires_at_ms"] = json!(expires);
    });
    let mut writer = Box::pin(h.management.refresh_browser_credential(input));
    assert!(futures::poll!(&mut writer).is_pending());
    tokio::time::sleep(Duration::from_millis(
        expires.saturating_sub(trove_browser_contract::unix_ms().unwrap()) + 1,
    ))
    .await;
    tx.commit().await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, Error::BrowserCredential(cause)
        if matches!(cause.as_ref(), trove_browser_contract::Error::Expired)));
    assert_eq!(
        h.management
            .store
            .credential_state(&account.id)
            .await
            .unwrap()
            .revision,
        0
    );
    h.management.remove_plugin(PROVIDER).await.unwrap();
    server.close().await;
    assert!(h.finish().await.is_none());
}
