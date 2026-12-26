#![cfg(unix)]
#[path = "browser_rule_support/provider.rs"]
mod browser_provider;
#[path = "browser_rule_support/rules.rs"]
mod browser_rules;
#[path = "process_contract/operator_cli.rs"]
mod operator_cli;
#[path = "process_contract/ordinary.rs"]
mod ordinary;
#[path = "process_contract/private_admission.rs"]
mod private_admission;
#[path = "subscription_runs/mod.rs"]
mod subscription_runs;
mod support;
use futures::FutureExt;
use std::time::Duration;
use support::*;
use trove_management::{api::*, rpc};
use weft_plugin_sdk::{CancellationToken, Server};

fn source(remote: &str, execution_node_id: String) -> Source {
    Source {
        id: id(),
        workspace_id: "contract".into(),
        provider: "management-fixture".into(),
        execution_node_id,
        remote_id: remote.into(),
        label: "fixture".into(),
        entry_name: "fixture.bin".into(),
        enabled: true,
        ..Default::default()
    }
}

fn submit(source: &Source) -> Submit {
    Submit {
        start: Some(false),
        command_id: id(),
        source_id: source.id.clone(),
        artifact: "v1".into(),
        max_file_bytes: 1024 * 1024,
        ..Default::default()
    }
}

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin_with_environment() {
    assert_eq!(
        std::env::var("TROVE_REGISTRATION_VALUE").unwrap(),
        "explicit value=one\n二"
    );
    assert_eq!(std::env::var("TROVE_REGISTRATION_EMPTY").unwrap(), "");
    assert_eq!(
        std::env::var("TROVE_PROVIDER_EXTRA_ROOT").unwrap(),
        "/operator-selected-fixture-parent"
    );
    assert_eq!(
        std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION").unwrap(),
        weft_plugin_sdk::PROTOCOL_VERSION.to_string()
    );
    assert_ne!(
        std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap(),
        std::ffi::OsString::from("/not-the-host-socket")
    );
    assert!(std::env::var_os("WEFT_PLUGIN_INHERITED_FD").is_none());
    let closed = std::path::PathBuf::from(std::env::var_os("TROVE_REGISTRATION_CLOSED").unwrap());
    assert!(closed.is_absolute());
    fixture_plugin();
    // Written only after the original SDK server has actually returned.
    std::fs::write(closed, b"sdk-server-returned").unwrap();
}

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin_empty_environment() {
    for key in [
        "TROVE_REGISTRATION_VALUE",
        "TROVE_REGISTRATION_EMPTY",
        "TROVE_PROVIDER_EXTRA_ROOT",
    ] {
        assert!(std::env::var_os(key).is_none());
    }
    fixture_plugin();
}

fn registration_fixture_entry(h: &Harness, entry: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let executable = std::env::current_exe().unwrap();
    let executable = executable.to_str().unwrap().replace('\'', "'\\''");
    let path = h.root.path().join(entry);
    // Test entry only: exec the existing SDK fixture without assigning any env.
    // The real RPC and Host supply every environment value observed above.
    std::fs::write(
        &path,
        format!("#!/bin/sh\nexec '{executable}' --exact '{entry}' --ignored --nocapture\n"),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_registration_environment_reaches_sdk_child_and_removes_then_closes() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    client
        .remove_plugin(PluginKey {
            plugin_id: "management-fixture".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let empty = registration_fixture_entry(&h, "fixture_plugin_empty_environment");
    let configured = registration_fixture_entry(&h, "fixture_plugin_with_environment");
    let closed = h.root.path().join("environment.closed");
    let configured_map = serde_json::to_vec(&serde_json::json!({
        "TROVE_REGISTRATION_VALUE": "explicit value=one\n二",
        "TROVE_REGISTRATION_EMPTY": "",
        "TROVE_PROVIDER_EXTRA_ROOT": "/operator-selected-fixture-parent",
        "TROVE_REGISTRATION_CLOSED": closed.to_str().unwrap(),
        "WEFT_PLUGIN_SOCKET": "/not-the-host-socket",
        "WEFT_PLUGIN_PROTOCOL_VERSION": "not-the-host-protocol",
        "WEFT_PLUGIN_INHERITED_FD": "77"
    }))
    .unwrap();
    let mut boundary_map = b"{}".to_vec();
    boundary_map.resize(64 * 1024, b' ');
    for (executable, input) in [
        (&empty, None),
        (&empty, Some(boundary_map)),
        (&configured, Some(configured_map)),
    ] {
        let mut args = vec![
            "plugin",
            "register",
            "management-fixture",
            "v1",
            executable.to_str().unwrap(),
        ];
        if input.is_some() {
            args.push("--env-stdin");
        }
        let output = h.cli(&args, input.as_deref().unwrap_or_default()).await;
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        let plugin: Plugin = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(plugin.plugin_id, "management-fixture");
        assert_eq!(plugin.artifact, "v1");
        assert!(!plugin.instance_id.is_empty());
        assert_eq!(h.management.plugins().await.plugins, vec![plugin]);
        assert!(!closed.exists());
        client
            .remove_plugin(PluginKey {
                plugin_id: "management-fixture".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(h.management.plugins().await.plugins.is_empty());
        if executable == &configured {
            assert_eq!(std::fs::read(&closed).unwrap(), b"sdk-server-returned");
        }
    }
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_registration_cli_binds_declaration_to_public_prepare() {
    let h = Harness::open().await;
    h.management
        .remove_plugin("management-fixture")
        .await
        .unwrap();
    let executable = registration_fixture_entry(&h, "fixture_plugin_empty_environment");
    let mut declaration = browser_rules::declaration("trove.alpha");
    declaration.provider = "management-fixture".into();
    let path = h.root.path().join("browser-credentials.v1.json");
    std::fs::write(&path, serde_json::to_vec(&declaration).unwrap()).unwrap();
    let output = h
        .cli(
            &[
                "plugin",
                "register",
                "management-fixture",
                "v1",
                executable.to_str().unwrap(),
                "--browser-credentials",
                path.to_str().unwrap(),
            ],
            &[],
        )
        .await;
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let plugin: Plugin = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        (plugin.plugin_id.as_str(), plugin.artifact.as_str()),
        ("management-fixture", "v1")
    );
    let account_id = id();
    let client = rpc::connect(&h.socket).await.unwrap();
    client
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.clone(),
                        provider: "management-fixture".into(),
                        remote_id: id(),
                        label: "Declaration selected by CLI".into(),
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
    let binding = client
        .prepare_browser_credential(AccountKey {
            account_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let rule = declaration.rule_ref("v1").unwrap();
    assert_eq!(binding.rule.provider, rule.provider);
    assert_eq!(binding.rule.artifact, rule.artifact);
    assert_eq!(binding.rule.declaration_digest, rule.declaration_digest);
    assert_eq!(
        binding.collection_json,
        serde_json::to_vec(&declaration.collection).unwrap()
    );
    assert_eq!(binding.account_revision, 1);
    assert_eq!(
        (binding.credential.present, binding.credential.revision),
        (false, 0)
    );
    let mut watch = BrowserWatchBinding {
        binding_id: id(),
        account_id: binding.account.id.clone(),
        browser_id: id(),
        tab_id: 7,
        page_url: "https://alpha.example/home".into(),
        extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        enabled: true,
        ..Default::default()
    };
    let mut wrong_origin = watch.clone();
    wrong_origin.page_url = "https://unrelated.example/home".into();
    let error = client
        .put_browser_watch_binding(PutBrowserWatchBindingRequest {
            binding: Some(wrong_origin).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::InvalidArgument);
    assert!(
        client
            .list_browser_watch_bindings(Empty::default())
            .await
            .unwrap()
            .into_owned()
            .bindings
            .is_empty()
    );
    let saved = client
        .put_browser_watch_binding(PutBrowserWatchBindingRequest {
            binding: Some(watch.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(saved.revision, 1);
    assert_eq!(saved.binding.as_option(), Some(&watch));
    assert_eq!(
        client
            .list_browser_watch_bindings(Empty::default())
            .await
            .unwrap()
            .into_owned()
            .bindings,
        vec![saved.clone()]
    );
    assert_eq!(
        client
            .credential_state(AccountKey {
                account_id: watch.account_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned(),
        binding.credential.into_option().unwrap()
    );
    h.management
        .remove_plugin("management-fixture")
        .await
        .unwrap();
    let error = client
        .put_browser_watch_binding(PutBrowserWatchBindingRequest {
            binding: Some(watch.clone()).into(),
            expected_revision: 1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::NotFound);
    let deleted = client
        .delete_credential(CredentialDelete {
            account_id: watch.account_id.clone(),
            command_id: id(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    // Withdrawal or a private tombstone cannot prevent an explicit local disable.
    watch.enabled = false;
    let disabled = client
        .put_browser_watch_binding(PutBrowserWatchBindingRequest {
            binding: Some(watch.clone()).into(),
            expected_revision: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(disabled.revision, 2);
    assert_eq!(disabled.binding.as_option(), Some(&watch));
    assert_eq!(
        client
            .list_browser_watch_bindings(Empty::default())
            .await
            .unwrap()
            .into_owned()
            .bindings,
        vec![disabled]
    );
    assert_eq!(
        client
            .credential_state(AccountKey {
                account_id: watch.account_id,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned(),
        deleted
    );
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_registration_environment_invalid_input_is_typed_and_never_echoed() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let before = h.management.plugins().await;
    for (key, value) in [
        ("", "ENV_NEVER_ECHO"),
        ("has=equals", "ENV_NEVER_ECHO"),
        ("has\0nul", "ENV_NEVER_ECHO"),
        ("KEY", "ENV_NEVER_ECHO\0value"),
    ] {
        let error = client
            .register_plugin(PluginRegistration {
                plugin_id: "invalid-environment".into(),
                artifact: "v1".into(),
                executable: "/not-a-plugin".into(),
                env: [(key.into(), value.into())].into_iter().collect(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, connectrpc::ErrorCode::InvalidArgument);
        assert!(!format!("{error:?}").contains("ENV_NEVER_ECHO"));
        let bytes = serde_json::to_vec(&std::collections::BTreeMap::from([(key, value)])).unwrap();
        let output = h
            .cli(
                &[
                    "plugin",
                    "register",
                    "invalid-environment",
                    "v1",
                    "/not-a-plugin",
                    "--env-stdin",
                ],
                &bytes,
            )
            .await;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(
            !String::from_utf8(output.stderr)
                .unwrap()
                .contains("ENV_NEVER_ECHO")
        );
        assert_eq!(h.management.plugins().await, before);
    }
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_registration_environment_stdin_requires_bounded_json_string_map() {
    let h = Harness::open().await;
    let before = h.management.plugins().await;
    let invalid_json: [&[u8]; 5] = [
        b"",
        b"[]",
        b"null",
        br#"{"KEY":false,"SECRET":"ENV_NEVER_ECHO"}"#,
        br#"{"KEY":"ENV_NEVER_ECHO""#,
    ];
    for input in invalid_json {
        let output = h
            .cli(
                &[
                    "plugin",
                    "register",
                    "invalid-environment",
                    "v1",
                    "/not-a-plugin",
                    "--env-stdin",
                ],
                input,
            )
            .await;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim(),
            "stdin 必须为环境变量字符串映射 JSON"
        );
        assert_eq!(h.management.plugins().await, before);
    }
    let output = h
        .cli(
            &[
                "plugin",
                "register",
                "invalid-environment",
                "v1",
                "/not-a-plugin",
                "--env-stdin",
            ],
            &vec![b' '; 64 * 1024 + 1],
        )
        .await;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap().trim(),
        "stdin 超出输入预算"
    );
    assert_eq!(h.management.plugins().await, before);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_and_cli_import_real_plugin_bytes_and_reopen_mapping() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let source = source("file", h.platform.identity().await.unwrap());
    let command = mutation(source.clone());
    let bytes = serde_json::to_vec(&command).unwrap();
    let written = h.cli(&["mutate"], &bytes).await;
    assert!(
        written.status.success(),
        "{}",
        String::from_utf8_lossy(&written.stderr)
    );
    let receipt: Receipt = serde_json::from_slice(&written.stdout).unwrap();
    let duplicate = client.mutate(command).await.unwrap().into_owned();
    assert!(duplicate.duplicate);
    assert_eq!(receipt.sequence, duplicate.sequence);
    let submit = submit(&source);
    assert_eq!(
        client
            .submit_job(submit.clone())
            .await
            .unwrap()
            .into_owned()
            .state,
        "pending"
    );
    let execution = h.management.start(start(&submit.command_id)).await.unwrap();
    drop(execution); // Only the observer disappears; the real byte/SQL task runs.
    let completed = tokio::time::timeout(
        Duration::from_secs(15),
        h.management.wait(&submit.command_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            completed.state.as_str(),
            completed.published_files,
            completed.published_bytes
        ),
        ("completed", 1, CONTENT.len() as u64)
    );
    let mappings = client
        .list_mappings(MappingPage {
            command_id: submit.command_id.clone(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(mappings.mappings.len(), 1);
    let item_id = mappings.mappings[0].item_id.clone();
    assert_eq!(
        uuid::Uuid::parse_str(&item_id).unwrap().to_string(),
        item_id
    );
    let space = weft_storage::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "contract".into(),
    };
    let fact = h
        .platform
        .item_local_file(&space, &item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fact.status, weft_storage::items::LocalFileStatus::Ready);
    assert_eq!(fact.verified_bytes, CONTENT.len() as u64);
    let target = h
        .ingest
        .jobs()
        .targets(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: submit.command_id.clone(),
            },
            "",
            1,
        )
        .await
        .unwrap()
        .remove(0);
    let hash = target.intent.unwrap().file.unwrap().hash;
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&hash).await.unwrap())
            .await
            .unwrap(),
        CONTENT
    );
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    let listing = h.cli(&["job", "mappings", &submit.command_id], &[]).await;
    assert!(listing.status.success());
    assert!(
        String::from_utf8(listing.stdout)
            .unwrap()
            .contains(&item_id)
    );
    let denied = client
        .get_with_options(
            Key {
                kind: "source".into(),
                id: source.id.clone(),
                ..Default::default()
            },
            connectrpc::client::CallOptions::default().with_header("x-weft-pair", "remote"),
        )
        .await
        .unwrap_err();
    assert_eq!(denied.code, connectrpc::ErrorCode::PermissionDenied);
    drop(client);
    h.management.close().await.unwrap();
    h.transport_stop.cancel();
    h.server.abort();
    let _ = h.server.await;
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    let url = format!(
        "sqlite:{}",
        h.platform
            .connection()
            .get_sqlite_connection_pool()
            .connect_options()
            .get_filename()
            .display()
    );
    let root = h.root;
    drop(h.management);
    drop(h.ingest);
    std::sync::Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    let platform = weft_storage::Store::open(&url).await.unwrap();
    let store = trove_management::ManagementStore::open(&platform)
        .await
        .unwrap();
    assert_eq!(
        store
            .get(Key {
                kind: "source".into(),
                id: source.id,
                ..Default::default()
            })
            .await
            .unwrap()
            .revision,
        1
    );
    let durable = weft_ingest::JobStore::new(&platform)
        .target(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: submit.command_id,
            },
            &mappings.mappings[0].target_key,
        )
        .await
        .unwrap();
    assert_eq!(durable.item_id.as_deref(), Some(item_id.as_str()));
    drop(store);
    platform.close().await.unwrap();
    drop(root);
}

async fn start_fixture_job(h: &Harness, remote: &str) -> (String, trove_management::Execution) {
    let source = source(remote, h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let job = submit(&source);
    h.management.submit(job.clone()).await.unwrap();
    let execution = h.management.start(start(&job.command_id)).await.unwrap();
    (job.command_id, execution)
}

async fn reject_route_retirement(h: &Harness) {
    use sea_orm::ConnectionTrait;
    h.platform
        .connection()
        .execute_unprepared(
            "CREATE TRIGGER reject_retirement BEFORE DELETE ON weft_route_attempt
         BEGIN SELECT RAISE(ABORT, 'fixture retirement unavailable'); END",
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_withdrawal_replays_only_the_settled_failure() {
    use std::sync::Arc;
    for reject_notification in [false, true] {
        let fault = CancellationToken::new();
        let observer = fault.clone();
        let h = Harness::database_with_completion(
            None,
            Some(Arc::new(move || {
                let reject = observer.is_cancelled();
                Box::pin(async move {
                    if reject {
                        Err(weft_core::ConnectError::internal(
                            "fixture withdrawal notification",
                        ))
                    } else {
                        Ok(())
                    }
                })
            })),
        )
        .await;
        let (command, execution) = start_fixture_job(&h, "auth-failure").await;
        let first = execution.wait().await.unwrap_err();
        assert_eq!(first.cause.code(), connectrpc::ErrorCode::Unauthenticated);
        if reject_notification {
            fault.cancel();
        }
        let withdrawn = h.management.cancel(&command).await.unwrap_err();
        assert_eq!(withdrawn.cause.code(), first.cause.code());
        assert_eq!(
            h.management.wait(&command).await.unwrap_err().id,
            withdrawn.id
        );
        assert_eq!(h.management.job(&command).await.unwrap().state, "cancelled");
        assert_eq!(execution.wait().await.unwrap_err().id, first.id);
        seal_idle(&h).await;
        let shutdown = h.management.close_for_shutdown().await;
        if reject_notification {
            let failure = shutdown.unwrap_err();
            assert_eq!(failure.id, withdrawn.id);
            assert!(matches!(&failure.cause,
                trove_management::Error::Ingest(weft_ingest::Error::Cleanup { cleanup, .. })
                    if matches!(cleanup.as_ref(), weft_ingest::Error::Completion(_))));
        } else {
            shutdown.unwrap();
        }
        assert_eq!(h.finish().await, Some(first.id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_route_retirement_preserves_publication_index_and_strict_first_failure() {
    let h = Harness::open().await;
    reject_route_retirement(&h).await;
    let (command, execution) = start_fixture_job(&h, "file").await;
    let job = execution.wait().await.unwrap();
    assert_eq!(job.state, "completed");
    assert_eq!(job.published_files, 1);
    let index = h
        .management
        .job_results(MappingPage {
            command_id: command,
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(index.coverage, "complete");
    assert!(index.indexed_at_ms.is_some());
    assert_eq!(index.results.len(), 1);
    let (_, failed) = start_fixture_job(&h, "auth-failure").await;
    let first = failed.wait().await.unwrap_err();
    seal_idle(&h).await;
    assert_eq!(h.management.close().await.unwrap_err().id, first.id);
    let shutdown = h.management.close_for_shutdown().await.unwrap_err();
    assert!(matches!(
        shutdown.cause,
        trove_management::Error::Route(weft_route::RouteError::Storage)
    ));
    assert_eq!(h.finish().await, Some(first.id));
}

async fn seal_idle(h: &Harness) {
    let status = h.management.begin_drain(30_000).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !h
            .management
            .drain_status(status.token.clone())
            .await
            .unwrap()
            .ready
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let sealed = h.management.seal_drain(status.token).await.unwrap();
    assert!(sealed.ready);
    assert_eq!((sealed.active, sealed.queued, sealed.routes), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_keeps_later_notification_fault_after_settled_provider_failure() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let fail = Arc::new(AtomicBool::new(false));
    let notify = fail.clone();
    let h = Harness::database_with_completion(
        None,
        Some(Arc::new(move || {
            let reject = notify.load(Ordering::SeqCst);
            Box::pin(async move {
                if reject {
                    Err(weft_core::ConnectError::unauthenticated(
                        "private notification detail",
                    ))
                } else {
                    Ok(())
                }
            })
        })),
    )
    .await;
    let source = source("auth-failure", h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let run = async || {
        let job = submit(&source);
        h.management.submit(job.clone()).await.unwrap();
        let execution = h.management.start(start(&job.command_id)).await.unwrap();
        let failure = execution.wait().await.unwrap_err();
        assert_eq!(
            h.management.job(&job.command_id).await.unwrap().state,
            "failed"
        );
        failure
    };
    let first = run().await;
    fail.store(true, Ordering::SeqCst);
    let second = run().await;
    assert_ne!(first.id, second.id);
    assert_eq!(first.cause.code(), second.cause.code());
    assert!(matches!(&second.cause,
        trove_management::Error::Ingest(weft_ingest::Error::Cleanup { cleanup, .. })
            if matches!(cleanup.as_ref(), weft_ingest::Error::Completion(_))));
    seal_idle(&h).await;
    assert_eq!(h.management.close().await.unwrap_err().id, first.id);
    assert_eq!(
        h.management.close_for_shutdown().await.unwrap_err().id,
        second.id
    );
    assert_eq!(
        h.management.close_for_shutdown().await.unwrap_err().id,
        second.id
    );
    assert!(h.ingest.close_for_shutdown().await.is_err());
    assert_eq!(h.finish().await, Some(first.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failures_reuse_one_error_id_and_cli_never_echoes_provider_text() {
    let h = Harness::open().await;
    let source = source("auth-failure", h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let submit = submit(&source);
    h.management.submit(submit.clone()).await.unwrap();
    let execution = h.management.start(start(&submit.command_id)).await.unwrap();
    let first = execution.wait().await.unwrap_err();
    let second = h.management.wait(&submit.command_id).await.unwrap_err();
    assert_eq!(first.id, second.id);
    let output = h.cli(&["job", "wait", &submit.command_id], &[]).await;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(&first.id));
    assert!(!stderr.contains("fixture authentication rejected"));
    let job = h.management.job(&submit.command_id).await.unwrap();
    assert_eq!(job.state, "failed");
    assert_eq!(job.error_id.as_deref(), Some(first.id.as_str()));
    seal_idle(&h).await;
    h.management.close_for_shutdown().await.unwrap();
    h.ingest.close_for_shutdown().await.unwrap();
    assert_eq!(
        h.management.wait(&submit.command_id).await.unwrap_err().id,
        first.id
    );
    assert_eq!(h.management.close().await.unwrap_err().id, first.id);
    assert!(h.ingest.close().await.unwrap_err().is_provider_failure());
    h.management.close_for_shutdown().await.unwrap();
    h.transport_stop.cancel();
    h.server.abort();
    let _ = h.server.await;
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    let log = std::fs::read_to_string(h.root.path().join("logs/host.jsonl")).unwrap();
    assert_eq!(
        log.lines().filter(|line| line.contains(&first.id)).count(),
        1
    );
    assert!(!log.contains("fixture authentication rejected"));
    let event: serde_json::Value =
        serde_json::from_str(log.lines().find(|line| line.contains(&first.id)).unwrap()).unwrap();
    assert_eq!(event["fields"]["error"], "plugin.rpc/unauthenticated");
    assert_eq!(event["fields"]["cleanup_error"], "");
    drop(h.management);
    drop(h.ingest);
    std::sync::Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cancel_drains_provider_and_prevents_publication() {
    let h = Harness::open().await;
    let source = source("blocked", h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let submit = submit(&source);
    h.management.submit(submit.clone()).await.unwrap();
    let execution = h.management.start(start(&submit.command_id)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        h.management.cancel(&submit.command_id).await.unwrap().state,
        "cancelled"
    );
    assert_eq!(execution.wait().await.unwrap().published_files, 0);
    assert!(
        h.management
            .mappings(MappingPage {
                command_id: submit.command_id,
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .mappings
            .is_empty()
    );
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    h.management.close().await.unwrap();
    h.transport_stop.cancel();
    h.server.abort();
    let _ = h.server.await;
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    drop(h.management);
    drop(h.ingest);
    std::sync::Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_job_cancel_finishes_while_all_provider_slots_stay_occupied() {
    let h = Harness::open().await;
    // A repeated source/target waits for its publication slot before Read.
    // Use independent sources to saturate only the shared provider limit.
    let node = h.platform.identity().await.unwrap();
    let blocked_request = async || {
        let source = source(&format!("blocked-slot:{}", id()), node.clone());
        let request = submit(&source);
        h.management.store.mutate(mutation(source)).await.unwrap();
        request
    };
    let mut running = Vec::new();
    let capacity = h.host.capacity().per_provider();
    for _ in 0..capacity {
        let request = blocked_request().await;
        h.management.submit(request.clone()).await.unwrap();
        let execution = h
            .management
            .start(start(&request.command_id))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), h.events.accept())
            .await
            .unwrap()
            .unwrap();
        running.push((request.command_id, execution));
    }
    route_counts(&h, capacity, 0).await;
    let request = blocked_request().await;
    h.management.submit(request.clone()).await.unwrap();
    let execution = h
        .management
        .start(start(&request.command_id))
        .await
        .unwrap();
    route_counts(&h, capacity, 0).await;
    // The plugin limit holds this job before its durable claim or route request.
    let queued = h.management.job(&request.command_id).await.unwrap();
    assert_eq!(queued.state, "pending");
    assert_eq!(
        (queued.attempt, queued.targets, queued.published_files),
        (Some(0), 0, 0)
    );
    let client = rpc::connect(&h.socket).await.unwrap();
    let cancelled = tokio::time::timeout(
        Duration::from_secs(5),
        client.cancel_job(JobKey {
            command_id: request.command_id.clone(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_owned();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(
        (
            cancelled.attempt,
            cancelled.targets,
            cancelled.published_files
        ),
        (queued.attempt, 0, 0)
    );
    assert_eq!(cancelled, execution.wait().await.unwrap());
    assert_eq!(
        cancelled,
        h.management.wait(&request.command_id).await.unwrap()
    );
    assert_eq!(
        cancelled,
        h.management.cancel(&request.command_id).await.unwrap()
    );
    route_counts(&h, capacity, 0).await;
    for (id, execution) in &running {
        assert!(execution.wait().now_or_never().is_none());
        assert_eq!(h.management.job(id).await.unwrap().state, "running");
    }
    assert!(
        h.management
            .mappings(MappingPage {
                command_id: request.command_id.clone(),
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .mappings
            .is_empty()
    );
    for (id, execution) in running {
        let cancelled = h.management.cancel(&id).await.unwrap();
        assert_eq!(cancelled, execution.wait().await.unwrap());
        assert_eq!(cancelled.published_files, 0);
    }
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_credential_prepare_refresh_connect_cli_and_close_contract() {
    let h = Harness::open().await;
    let browser = browser_provider::Registered::start(
        &h.management,
        h.root.path(),
        "trove.alpha",
        "fixture-v1",
        Some(browser_rules::declaration("trove.alpha")),
    )
    .await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let account_id = id();
    let selected = Account {
        id: account_id.clone(),
        provider: "trove.alpha".into(),
        remote_id: "user-selected-not-verified".into(),
        label: "browser credential fixture".into(),
        enabled: true,
        ..Default::default()
    };
    client
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(selected.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let before = client
        .prepare_browser_credential(AccountKey {
            account_id: account_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(before.account.clone().into_option().unwrap(), selected);
    assert_eq!(before.node_id, h.platform.identity().await.unwrap());
    assert_eq!(before.account_revision, 1);
    assert!(!before.credential.present);
    assert_eq!(before.credential.revision, 0);
    let request = RefreshBrowserCredentialRequest {
        account_id: account_id.clone(),
        expected_node_id: before.node_id,
        expected_account_revision: before.account_revision,
        expected_credential_revision: before.credential.revision,
        refresh_json: serde_json::to_vec(&browser_rules::envelope("trove.alpha", "fixture-v1", serde_json::json!({
            "cookie":"auth_token=synthetic-transport-secret; ct0=synthetic-csrf", "user_agent":"synthetic-transport-agent"
        }))).unwrap(),
        ..Default::default()
    };
    let bytes = serde_json::to_vec(&request).unwrap();
    let output = h.cli(&["credential", "refresh-browser"], &bytes).await;
    assert!(output.status.success());
    let saved: CredentialStatus = serde_json::from_slice(&output.stdout).unwrap();
    assert!(saved.present);
    assert_eq!(saved.revision, 1);
    assert!(output.stderr.is_empty());
    let stale = client
        .refresh_browser_credential(request)
        .await
        .unwrap_err();
    assert_eq!(stale.code, connectrpc::ErrorCode::Aborted);
    assert!(!format!("{stale:?}").contains("synthetic-transport"));
    let prepared = h
        .cli(&["credential", "prepare-browser", &account_id], &[])
        .await;
    assert!(prepared.status.success());
    let bound: BrowserCredentialBinding = serde_json::from_slice(&prepared.stdout).unwrap();
    assert_eq!(bound.account.into_option().unwrap(), selected);
    assert_eq!(bound.credential.into_option().unwrap(), saved);
    for bytes in [&output.stdout, &prepared.stdout, &prepared.stderr] {
        let text = String::from_utf8_lossy(bytes);
        assert!(!text.contains("synthetic-transport"));
        assert!(!text.contains("synthetic-csrf"));
        assert!(!text.contains("authenticated"));
    }
    let malformed = h
        .cli(
            &["credential", "refresh-browser"],
            br#"{"refreshJson":{"synthetic-transport-secret":true}}"#,
        )
        .await;
    assert!(!malformed.status.success());
    assert!(malformed.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&malformed.stderr).contains("synthetic-transport-secret"));
    let status = client
        .credential_state(AccountKey {
            account_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(status, saved);
    h.management.remove_plugin("trove.alpha").await.unwrap();
    browser.close().await;
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_connect_and_cli_require_cas_and_return_only_state() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let account_id = id();
    client
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.clone(),
                        provider: "management-fixture".into(),
                        remote_id: id(),
                        label: "credential contract".into(),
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
    for command in ["put", "delete"] {
        let missing = h.cli(&["credential", command, &account_id], &[]).await;
        assert!(!missing.status.success());
        assert!(missing.stdout.is_empty());
    }
    let initial = client
        .credential_state(AccountKey {
            account_id: account_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!initial.present);
    assert_eq!(initial.revision, 0);
    let secret = br#"{"credentials":{"token":"transport-secret-fixture"}}"#;
    let first = client
        .put_credential(CredentialWrite {
            command_id: ::uuid::Uuid::now_v7().to_string(),
            account_id: account_id.clone(),
            context_json: secret.to_vec(),
            expected_revision: 0,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(first.present);
    assert_eq!(first.revision, 1);
    let put = h
        .cli(
            &[
                "credential",
                "put",
                &account_id,
                "--expected-revision",
                "1",
                "--command-id",
                &id(),
            ],
            secret,
        )
        .await;
    assert!(
        put.status.success(),
        "{}",
        String::from_utf8_lossy(&put.stderr)
    );
    let second: CredentialStatus = serde_json::from_slice(&put.stdout).unwrap();
    assert!(second.present);
    assert_eq!(second.revision, 1);
    assert!(!String::from_utf8_lossy(&put.stdout).contains("transport-secret-fixture"));
    assert!(!String::from_utf8_lossy(&put.stderr).contains("transport-secret-fixture"));
    let stale = client
        .delete_credential(CredentialDelete {
            command_id: ::uuid::Uuid::now_v7().to_string(),
            account_id: account_id.clone(),
            expected_revision: 0,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stale.code, connectrpc::ErrorCode::Aborted);
    let deleted = h
        .cli(
            &[
                "credential",
                "delete",
                &account_id,
                "--expected-revision",
                "1",
                "--command-id",
                &id(),
            ],
            &[],
        )
        .await;
    assert!(
        deleted.status.success(),
        "{}",
        String::from_utf8_lossy(&deleted.stderr)
    );
    let state: CredentialStatus = serde_json::from_slice(&deleted.stdout).unwrap();
    assert!(!state.present);
    assert_eq!(state.revision, 2);
    let repeated = client
        .delete_credential(CredentialDelete {
            command_id: ::uuid::Uuid::now_v7().to_string(),
            account_id: account_id.clone(),
            expected_revision: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!repeated.present);
    assert_eq!(repeated.revision, 2);
    let status = h.cli(&["credential", "status", &account_id], &[]).await;
    assert!(status.status.success());
    let state: CredentialStatus = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(state, repeated);
    let stale_put = client
        .put_credential(CredentialWrite {
            command_id: ::uuid::Uuid::now_v7().to_string(),
            account_id,
            expected_revision: 0,
            context_json: secret.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stale_put.code, connectrpc::ErrorCode::Aborted);
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_job_projects_full_compacting_and_compacted_from_real_ingest_rows() {
    use sea_orm::{
        ConnectionTrait, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use weft_ingest::{JobKey as DurableKey, JobRecord};

    let h =
        Harness::database_with_budget(None, None, weft_ingest::jobs::JobBudget::new(2).unwrap())
            .await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let source = source("file", h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let request = submit(&source);
    let pending = h.management.submit(request.clone()).await.unwrap();
    assert_eq!(pending.attempt, Some(0));
    assert_eq!(pending.revision, Some(1));
    assert!(pending.compacted_result.is_none());
    let key = DurableKey {
        namespace: "trove".into(),
        command_id: request.command_id.clone(),
    };
    let frozen = h
        .ingest
        .jobs()
        .query(&key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    // The namespace also holds jobs without an ordinary file Binding. They
    // remain real weft-ingest records but cannot poison or appear in ListJobs.
    let mut unbound = frozen.request.clone();
    unbound.key.command_id = id();
    h.ingest.jobs().submit(unbound).await.unwrap();
    let scope = blake3::hash(
        &serde_json::to_vec(&(
            "trove.management-file.scope.v2",
            &source.id,
            &source.provider,
            &source.execution_node_id,
            "trove",
            &source.workspace_id,
        ))
        .unwrap(),
    )
    .to_hex()
    .to_string();
    assert_eq!(frozen.request.publication_scope, scope);
    assert!(frozen.request.expected_root.is_none());
    let owned = h
        .management
        .start(start(&request.command_id))
        .await
        .unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(15), owned.wait())
        .await
        .unwrap()
        .unwrap();
    let detailed = h
        .ingest
        .jobs()
        .query(&key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.attempt, Some(detailed.attempt));
    assert_eq!(completed.revision, Some(detailed.revision));
    assert_eq!(completed.published_files, 1);
    assert_eq!(completed.published_bytes, CONTENT.len() as u64);
    assert!(completed.compacted_result.is_none());

    // Persist precisely the public compactor's first durable boundary using
    // SeaQuery. Keep weft-ingest's real completed result/targets; do not fabricate a
    // receipt or change quota. This represents loss of owner before retirement.
    let tx = h.platform.connection().begin().await.unwrap();
    let changed = tx
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("details"), "compacting")
                .value(Alias::new("request"), Option::<Vec<u8>>::None)
                .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id)),
        )
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    tx.commit().await.unwrap();
    let JobRecord::Compacting(original) = h.ingest.jobs().query(&key).await.unwrap() else {
        panic!("actual ingest row must remain compacting");
    };
    assert_eq!(original.request_digest, frozen.request.digest().unwrap());
    let second = Submit {
        start: Some(false),
        command_id: id(),
        artifact: "v2".into(),
        max_file_bytes: 2 * 1024 * 1024,
        ..request.clone()
    };
    let full = client.submit_job(second.clone()).await.unwrap_err();
    assert_eq!(full.code, connectrpc::ErrorCode::ResourceExhausted);
    for compacted in [false, true] {
        if compacted {
            assert_eq!(h.ingest.compact_completed(&key).await.unwrap(), original);
        }
        let actual = client
            .get_job(JobKey {
                command_id: request.command_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(actual.state, "completed");
        assert_eq!((actual.attempt, actual.revision), (None, None));
        assert_eq!(actual.targets, original.targets);
        assert_eq!(actual.published_files, original.published_files);
        assert_eq!(actual.published_bytes, original.published_bytes);
        let projected = PublicationCompleted::from(original.clone());
        let expected = if compacted {
            job::CompactedResult::Compacted(projected.into())
        } else {
            job::CompactedResult::Compacting(projected.into())
        };
        assert_eq!(actual.compacted_result, Some(expected));
        assert_eq!(h.management.submit(request.clone()).await.unwrap(), actual);
        let listed = client
            .list_jobs(JobPage {
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(listed.jobs, vec![actual]);
    }
    h.management.submit(second.clone()).await.unwrap();
    let later = h
        .ingest
        .jobs()
        .query(&DurableKey {
            namespace: "trove".into(),
            command_id: second.command_id,
        })
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        later.request.publication_scope,
        frozen.request.publication_scope
    );
    assert_ne!(later.request_digest, frozen.request_digest);
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_frees_the_only_slot_and_keeps_the_command_receipt() {
    let h =
        Harness::database_with_budget(None, None, weft_ingest::jobs::JobBudget::new(1).unwrap())
            .await;
    let source = source("file", h.platform.identity().await.unwrap());
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let first = submit(&source);
    let second = submit(&source);
    h.management.submit(first.clone()).await.unwrap();
    let done = h
        .management
        .start(start(&first.command_id))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(done.state, "completed");
    assert!(matches!(
        h.management.submit(second.clone()).await,
        Err(trove_management::Error::Capacity
            | trove_management::Error::Job(weft_ingest::jobs::JobError::Capacity))
    ));
    let receipt = h
        .ingest
        .compact_completed(&weft_ingest::JobKey {
            namespace: "trove".into(),
            command_id: first.command_id.clone(),
        })
        .await
        .unwrap();
    h.management.submit(second).await.unwrap();
    let replay = h.management.submit(first.clone()).await.unwrap();
    assert_eq!(
        replay.compacted_result,
        Some(job::CompactedResult::Compacted(
            PublicationCompleted::from(receipt).into()
        ))
    );
    assert!(matches!(
        h.management
            .submit(Submit {
                artifact: "changed".into(),
                ..first
            })
            .await,
        Err(trove_management::Error::Conflict)
    ));
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_authorizer_cannot_issue_accept_or_revoke_private_configuration() {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };
    use std::sync::Arc;
    let h = Harness::open().await;
    let local = rpc::connect(&h.socket).await.unwrap();
    let live = local
        .get_browser_watch_live_status(Empty::default())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(live.availability, BrowserWatchAvailability::Unknown);
    assert!(live.bindings.is_empty());
    // The read has no attached session to observe and must not create one.
    assert_eq!(
        local
            .get_browser_watch_live_status(Empty::default())
            .await
            .unwrap()
            .into_owned(),
        live
    );
    drop(local);
    let path = h.root.path().join("ordinary-management.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let service = connectrpc::ConnectRpcService::new(
        Arc::new(rpc::Rpc::new(h.management.clone(), Arc::new(|_| Ok(()))))
            .register(connectrpc::Router::new()),
    );
    let stop = CancellationToken::new();
    let cancelled = stop.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
        let connection =
            builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
        tokio::pin!(connection);
        tokio::select! { result = &mut connection => result.unwrap(), _ = cancelled.cancelled() => {} }
    });
    let client = rpc::connect(&path).await.unwrap();
    // Even invalid secret-bearing input must be denied before parsing or SQL.
    for error in [
        client
            .media_feed_admin_with_options(
                MediaFeedAdminInput {
                    private_json: b"synthetic-must-not-be-parsed".to_vec(),
                    ..Default::default()
                },
                connectrpc::client::CallOptions::default()
                    .with_header("x-trove-management", "synthetic"),
            )
            .await
            .unwrap_err(),
        client
            .issue_private_grant(PrivateAccountInput {
                private_json: b"synthetic-must-not-be-parsed".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        client
            .accept_private_binding(PrivateAccountInput {
                private_json: b"synthetic-must-not-be-parsed".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        client
            .revoke_private_grant(PrivateGrantKey {
                grant_id: "synthetic-invalid-id".into(),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        client
            .sync_private_pull(PrivateAccountInput::default())
            .await
            .unwrap_err(),
        client
            .revoke_private_pull(PrivateAccountInput::default())
            .await
            .unwrap_err(),
        client
            .private_ack_status(PrivateAccountInput::default())
            .await
            .unwrap_err(),
        client
            .put_browser_watch_binding(PutBrowserWatchBindingRequest::default())
            .await
            .unwrap_err(),
        client
            .list_browser_watch_bindings(Empty::default())
            .await
            .unwrap_err(),
        client
            .get_browser_watch_live_status(Empty::default())
            .await
            .unwrap_err(),
    ] {
        assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
        assert!(!error.to_string().contains("synthetic"));
    }
    stop.cancel();
    server.await.unwrap();
    drop(client);
    assert!(h.finish().await.is_none());
}
