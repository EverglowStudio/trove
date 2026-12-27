use super::{Harness, id};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Output, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command};
use trove_core::library::{
    ItemMutation, ItemRef, Library,
    catalog::{Assertion, ExternalId, Record, SubscriptionDraft, WORK_TYPE},
};
use trove_management::{api::*, rpc};

fn json_output(out: Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

async fn profile_cli(file: &Path, args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_trove"))
        .args(args)
        .arg("--profiles-file")
        .arg(file)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    if !stdin.is_empty() {
        child.stdin.take().unwrap().write_all(stdin).await.unwrap();
    }
    drop(child.stdin.take());
    tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
        .await
        .unwrap()
        .unwrap()
}

fn private_file(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

async fn subscription(
    h: &Harness,
    workspace: &str,
    target: &str,
    enabled: bool,
) -> SubscriptionKey {
    h.management.ensure_subscription(EnsureSubscriptionRequest {
        command_id: id(), workspace_id: workspace.into(),
        draft_json: serde_json::to_vec(&json!({
            "kind":"collection", "title":target, "external_id":{"namespace":"synthetic.subject", "value":target},
            "source_provider":"management-fixture", "config":{"enabled":enabled,
              "interval_secs":86400, "execution_node_id":h.platform.identity().await.unwrap(), "route_policy":"direct"}
        })).unwrap(), ..Default::default()
    }).await.unwrap().key.into_option().unwrap()
}

async fn live_record(library: &Library, title: &str) -> String {
    library
        .catalog()
        .create(
            id(),
            Record {
                title: title.into(),
                type_id: WORK_TYPE.into(),
                properties: Default::default(),
                external_id: Some(ExternalId {
                    namespace: "synthetic.catalog".into(),
                    value: title.into(),
                }),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn profiles_connect_with_two_capabilities_and_the_remote_catalog_counts_only_visible_edges() {
    use weft_core::{CancellationToken, lan, rpc as platform_rpc};
    let h = Harness::open().await;
    let space = "synthetic.catalog";
    let library = Library::local(h.route_owner.clone(), space);
    library.catalog().initialize().await.unwrap();
    let parent = live_record(&library, "A").await;
    let child = live_record(&library, "B").await;
    let removed = live_record(&library, "C").await;
    for (from, to) in [(&parent, &child), (&parent, &removed), (&removed, &child)] {
        library
            .catalog()
            .link(
                id(),
                "synthetic.related".into(),
                from.clone(),
                to.clone(),
                Assertion {
                    source: "synthetic.fixture".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
    }
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(removed.clone()),
            }],
        )
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    assert_eq!(before.edge_count, 3);
    let local = rpc::connect(&h.socket).await.unwrap();
    for (source, expected) in [
        (&parent, vec!["synthetic.related"]),
        (&child, vec![]),
        (&removed, vec![]),
    ] {
        let names = local
            .list_catalog_relations(CatalogRelationsRequest {
                workspace: space.into(),
                source_item_ids: vec![source.clone()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(names.names, expected);
    }

    let dir = h.root.path();
    let bearer = id().replace('-', "");
    let management = id().replace('-', "");
    let keys = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert = keys.cert.pem();
    let config = lan::LanConfig::from_pem(
        cert.as_bytes(),
        keys.signing_key.serialize_pem().as_bytes(),
        &bearer,
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let profile = dir.join("remotes.toml");
    let cert_path = dir.join("public.pem");
    let bearer_path = dir.join("library.token");
    let management_path = dir.join("management.token");
    private_file(&bearer_path, &bearer);
    private_file(&management_path, &management);
    private_file(&cert_path, &cert);
    private_file(
        &profile,
        &format!(
            "[profiles.test]\nremote = {url:?}\nlibrary_token_file = {bearer_path:?}\nmanagement_token_file = {management_path:?}\ntrusted_cert_file = {cert_path:?}\ndefault_workspace = {space:?}\n"
        ),
    );
    let expected = management.clone();
    let handler = rpc::Rpc::new(
        h.management.clone(),
        Arc::new(move |ctx| {
            if ctx
                .header("x-trove-management")
                .and_then(|v| v.to_str().ok())
                == Some(expected.as_str())
            {
                Ok(())
            } else {
                Err(connectrpc::ConnectError::permission_denied("synthetic"))
            }
        }),
    )
    .with_trash_scope(
        trove_management::recently_deleted::TrashScope::library_owner(space).unwrap(),
    );
    let router = Arc::new(handler).register(platform_rpc::router(
        platform_rpc::Handler::for_workspace(h.route_owner.clone(), false, "trove", space),
    ));
    let stop = CancellationToken::new();
    let server = tokio::spawn(lan::serve_lan_service(
        listener,
        platform_rpc::configured_service(router),
        stop.clone(),
        config,
    ));
    let list = json_output(profile_cli(&profile, &["profile", "list"], &[]).await);
    assert_eq!(
        list,
        json!([{"name":"test","remote":url,"default_workspace":space,
        "library_token_file_exists":true,"management_token_file_exists":true,"trusted_cert_file_exists":true}])
    );
    assert_eq!(
        json_output(profile_cli(&profile, &["profile", "check", "test"], &[]).await)["ok"],
        true
    );
    // An authenticated node administrator may write but never read a link.
    // Invalid input stops before any outbound request or catalog change.
    let subscribe = [
        "--profile",
        "test",
        "routes",
        "subscribe",
        "alpha",
        "--direct",
    ];
    let private = b"https://synthetic-marker@feed.invalid/";
    let invalid = profile_cli(&profile, &subscribe, private).await;
    assert!(!invalid.status.success() && invalid.stdout.is_empty());
    let diagnostic = String::from_utf8_lossy(&invalid.stderr);
    assert!(diagnostic.contains("error_id=") && !diagnostic.contains("synthetic-marker"));
    let trash = ["--profile", "test", "recently-deleted", "list"];
    let empty: RecentlyDeletedEntries =
        serde_json::from_value(json_output(profile_cli(&profile, &trash, &[]).await)).unwrap();
    assert!(empty.entries.is_empty());
    let other = [&trash[..], &["--workspace", "synthetic.other"]].concat();
    assert!(!profile_cli(&profile, &other, &[]).await.status.success());
    private_file(&management_path, &id().replace('-', ""));
    assert!(!profile_cli(&profile, &trash, &[]).await.status.success());
    for (args, bytes) in [
        (&subscribe[..], &private[..]),
        (
            &[
                "--profile",
                "test",
                "routes",
                "refresh",
                "alpha",
                "--direct",
            ][..],
            &[][..],
        ),
        (&["--profile", "test", "routes", "list"][..], &[][..]),
    ] {
        let rejected = profile_cli(&profile, args, bytes).await;
        assert!(!rejected.status.success() && rejected.stdout.is_empty());
        let diagnostic = String::from_utf8_lossy(&rejected.stderr);
        assert!(
            diagnostic.contains("PermissionDenied") && !diagnostic.contains("synthetic-marker")
        );
    }
    let rejected = profile_cli(&profile, &["profile", "check", "test"], &[]).await;
    assert!(!rejected.status.success());
    let rejected_json: Value = serde_json::from_slice(&rejected.stdout).unwrap();
    assert_eq!(rejected_json["ok"], false);
    for token in [&management, &bearer] {
        assert!(!rejected_json.to_string().contains(token));
        assert!(!String::from_utf8_lossy(&rejected.stderr).contains(token));
    }
    private_file(&management_path, &management);
    fs::set_permissions(&cert_path, fs::Permissions::from_mode(0o666)).unwrap();
    assert!(
        !profile_cli(&profile, &["profile", "check", "test"], &[])
            .await
            .status
            .success()
    );
    fs::set_permissions(&cert_path, fs::Permissions::from_mode(0o644)).unwrap();

    let catalog = async |args: &[&str], input: &[u8]| {
        let args = [&["--profile", "test", "catalog"][..], args].concat();
        json_output(profile_cli(&profile, &args, input).await)
    };
    let views = catalog(&["views"], &[]).await;
    assert!(views.as_array().unwrap().iter().any(|view| {
        view["providers"]
            .as_array()
            .is_some_and(|providers| providers.iter().any(|p| p["id"] == "synthetic"))
    }));
    let opened = catalog(&["view-open", "trove:native"], &[]).await;
    let request = json!({"view":{"id":"trove:native","version":1},"directory":opened["root"],
        "generation":opened["generation"],"after":"","limit":8});
    let page = catalog(&["view-page"], &serde_json::to_vec(&request).unwrap()).await;
    let entry = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "synthetic")
        .unwrap();
    let lookup = catalog(&["view-lookup"], &serde_json::to_vec(&json!({"view":request["view"],"directory":request["directory"],"generation":request["generation"],"name":entry["name"]})).unwrap()).await;
    assert_eq!(lookup["entry"], *entry);
    let fetched = catalog(&["get", &parent], &[]).await;
    assert_eq!(fetched["summary"]["id"], parent);
    assert_eq!(
        catalog(&["lookup", "synthetic.catalog", "A"], &[]).await["entries"][0]["item"]["id"],
        parent
    );
    let stats = catalog(&["stats"], &[]).await;
    assert_eq!(stats["scanned_items"], before.item_count);
    assert_eq!(stats["by_type_id"][WORK_TYPE], 2);
    assert_eq!(stats["by_relation"], json!({"synthetic.related":1}));
    assert_eq!(stats["complete"], true);
    let partial = catalog(&["stats", "--max-items", "1", "--workspace", space], &[]).await;
    assert_eq!(
        (
            partial["complete"].as_bool(),
            partial["scanned_items"].as_u64()
        ),
        (Some(false), Some(1))
    );

    // Invalid file paths prove rejection precedes all connection setup, even credential reads.
    fs::remove_file(&bearer_path).unwrap();
    let command = id();
    for args in [
        vec!["init"],
        vec!["create", "--command-id", &command],
        vec!["link", "--command-id", &command],
        vec!["delete", &parent, "--command-id", &command],
        vec!["restore", &parent, "--command-id", &command],
        vec!["unlink", &command, "--command-id", &command],
        vec!["restore-edge", &command, "--command-id", &command],
    ] {
        for flags in [
            vec!["--profile", "test"],
            vec!["--remote", &url],
            vec![
                "--remote",
                &url,
                "--library-token-file",
                "missing",
                "--management-token-file",
                "missing",
            ],
        ] {
            let args = [
                flags.as_slice(),
                &["catalog", "--workspace", space],
                args.as_slice(),
            ]
            .concat();
            let out = profile_cli(&profile, &args, &[]).await;
            assert!(!out.status.success());
            assert!(
                String::from_utf8(out.stderr)
                    .unwrap()
                    .contains("LOCAL_ONLY")
            );
        }
    }
    assert_eq!(library.state().await.unwrap(), before);
    private_file(&bearer_path, &bearer);
    let scoped = subscription(&h, space, "synthetic.profile-default", true).await;
    let before_toggles = library.state().await.unwrap();
    for cmd in ["pause", "resume", "pause"] {
        json_output(
            profile_cli(
                &profile,
                &["--profile", "test", "subscription", cmd, &scoped.item_id],
                &[],
            )
            .await,
        );
        let state = h.management.get_subscription(scoped.clone()).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<SubscriptionDraft>(&state.draft_json)
                .unwrap()
                .config
                .enabled,
            cmd == "resume"
        );
    }
    let receipts = h
        .route_owner
        .item_page(weft_core::items::PageItems {
            space: library.space(),
            epoch: Some(before_toggles.epoch),
            after: before_toggles.head,
            limit: 8,
        })
        .await
        .unwrap();
    let ids = receipts
        .entries
        .into_iter()
        .map(|entry| uuid::Uuid::parse_str(&entry.manifest.command_id).unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len(), 3);
    assert!(ids.iter().all(|id| id.get_version_num() == 7));
    let summary = json_output(
        profile_cli(
            &profile,
            &["--profile", "test", "subscription", "summary"],
            &[],
        )
        .await,
    );
    assert_eq!(summary["subscriptions"][0]["item_id"], scoped.item_id);
    stop.cancel();
    server.await.unwrap().unwrap();
    drop(library);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn subscription_toggles_replay_without_losing_concurrent_edits_and_summary_pages_one_workspace()
 {
    let h = Harness::open().await;
    let workspace = "synthetic.summary";
    let key = subscription(&h, workspace, "synthetic.subject", true).await;
    let cli = async |args: &[&str], stdin: &[u8]| {
        let args = [&["subscription"][..], args, &["--workspace", workspace]].concat();
        h.cli(&args, stdin).await
    };
    let toggle_id = id();
    let first = json_output(cli(&["pause", &key.item_id, "--command-id", &toggle_id], &[]).await);
    json_output(cli(&["resume", &key.item_id], &[]).await);
    let replay = json_output(cli(&["pause", &key.item_id, "--command-id", &toggle_id], &[]).await);
    assert_eq!(replay["key"]["itemId"], key.item_id);
    assert_eq!(replay["draftJson"], first["draftJson"]);
    assert!(
        !cli(&["resume", &key.item_id, "--command-id", &toggle_id], &[])
            .await
            .status
            .success()
    );
    let read_entry = async || h.management.get_subscription(key.clone()).await.unwrap();
    let read = async || {
        let entry = read_entry().await;
        serde_json::from_slice::<SubscriptionDraft>(&entry.draft_json)
            .unwrap()
            .config
    };
    let entry = read_entry().await;
    let mut edited = serde_json::from_slice::<SubscriptionDraft>(&entry.draft_json)
        .unwrap()
        .config;
    assert!(edited.enabled);
    edited.interval_secs = 742;
    let pause_args = ["pause", &key.item_id];
    let (changed, paused) = tokio::join!(
        h.management.update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&edited).unwrap(),
            expected_revision: entry.revision,
            ..Default::default()
        }),
        cli(&pause_args, &[])
    );
    json_output(paused);
    if let Err(error) = changed {
        assert_eq!(error.code(), connectrpc::ErrorCode::Aborted);
        let refreshed = read_entry().await;
        let mut latest = serde_json::from_slice::<SubscriptionDraft>(&refreshed.draft_json)
            .unwrap()
            .config;
        assert!(!latest.enabled);
        latest.interval_secs = 742;
        h.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&latest).unwrap(),
                expected_revision: refreshed.revision,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    assert_eq!(read().await.interval_secs, 742);
    json_output(cli(&["pause", &key.item_id], &[]).await);
    assert!(!read().await.enabled);
    let window = id();
    json_output(
        cli(
            &[
                "backfill",
                &key.item_id,
                "--window-id",
                &window,
                "--after-text",
                "开始",
                "--through-text",
                "结束",
                "--dry-run",
            ],
            b"invalid stdin",
        )
        .await,
    );
    let get = h.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(get.runtime.backfills[0].after, "开始".as_bytes());
    assert_eq!(get.runtime.backfills[0].through, "结束".as_bytes());
    assert!(get.runtime.backfills[0].dry_run);
    assert!(
        !cli(
            &[
                "backfill",
                &key.item_id,
                "--window-id",
                &window,
                "--after-text",
                "new",
                "--through-text",
                "end",
                "--expected-revision",
                "9"
            ],
            &[]
        )
        .await
        .status
        .success()
    );
    assert!(
        !cli(&["backfill", &key.item_id, "--dry-run"], b"{}")
            .await
            .status
            .success()
    );
    json_output(
        cli(
            &["backfill", &key.item_id],
            &serde_json::to_vec(&json!({"windowId":id(),"after":"AP8=","through":"b2s="})).unwrap(),
        )
        .await,
    );
    let get = h.management.get_subscription(key.clone()).await.unwrap();
    assert!(
        get.runtime
            .backfills
            .iter()
            .any(|w| w.after == [0, 255] && w.through == b"ok")
    );
    for index in 0..33 {
        subscription(&h, workspace, &format!("synthetic.entry-{index}"), false).await;
    }
    let other = subscription(&h, "synthetic.other", "synthetic.hidden", true).await;
    let result = json_output(cli(&["summary"], &[]).await);
    let entries = result["subscriptions"].as_array().unwrap();
    assert_eq!(entries.len(), 34);
    assert!(!entries.iter().any(|e| e["item_id"] == other.item_id));
    let row = entries
        .iter()
        .find(|e| e["item_id"] == key.item_id)
        .unwrap();
    assert_eq!(row["backfill_pending"], 2);
    assert_eq!(row["enabled"], false);
    for field in [
        "provider_id",
        "paused_reason",
        "last_state",
        "last_error",
        "last_diagnostic_label",
        "last_run_at_ms",
        "next_check_at_ms",
        "backfill_completed",
        "retry_count",
        "skip_count",
    ] {
        assert!(row.get(field).is_some(), "{field}");
    }
    assert!(h.finish().await.is_none());
}

const DIAGNOSTIC_SPACE: &str = "synthetic.diagnostic";
const DIAGNOSTIC_LABEL: &str = "plugin.rpc/failed_precondition/synthetic.folder_invalid";

async fn durable_host(disk: &Path) -> Harness {
    Harness::database_with_logs(
        Some(format!("sqlite:{}", disk.join("durable.db").display())),
        None,
        Default::default(),
        Some(disk.join("logs")),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn one_static_failure_survives_host_restart_in_job_logs_runs_and_digest() {
    let disk = tempfile::tempdir().unwrap();
    let h = durable_host(disk.path()).await;
    let key = subscription(&h, DIAGNOSTIC_SPACE, "synthetic.expired", true).await;
    h.management.start_scheduler(DIAGNOSTIC_SPACE);
    let run = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let history = h
                .management
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(key.clone()).into(),
                    limit: 1,
                    newest_first: true,
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = history.runs.into_iter().find(|r| r.state == "failed") {
                break run;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(run.diagnostic_label.as_deref(), Some(DIAGNOSTIC_LABEL));
    assert!(h.finish().await.is_some());
    fs::write(
        disk.path().join("ids.json"),
        serde_json::to_vec(&[run.command_id, key.item_id]).unwrap(),
    )
    .unwrap();
    let restarted = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(std::env::current_exe().unwrap())
            .current_dir(disk.path())
            .args([
                "--exact",
                "operator_cli::read_diagnostics_after_restart",
                "--ignored",
                "--nocapture",
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        restarted.status.success(),
        "{}",
        String::from_utf8_lossy(&restarted.stderr)
    );
    assert_eq!(
        fs::read_to_string(disk.path().join("verified")).unwrap(),
        DIAGNOSTIC_LABEL
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "fresh host process for the durable diagnostic contract"]
async fn read_diagnostics_after_restart() {
    let disk = std::env::current_dir().unwrap();
    let [command_id, item_id]: [String; 2] =
        serde_json::from_slice(&fs::read(disk.join("ids.json")).unwrap()).unwrap();
    let h = durable_host(&disk).await;
    h.management
        .remove_plugin("management-fixture")
        .await
        .unwrap();
    let job = json_output(h.cli(&["job", "get", &command_id], &[]).await);
    assert_eq!(job["failure"]["diagnosticLabel"], DIAGNOSTIC_LABEL);
    let logs = json_output(
        h.cli(&["logs", "query", "--job-id", &command_id], &[])
            .await,
    );
    assert!(
        logs["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["diagnosticLabel"] == DIAGNOSTIC_LABEL)
    );
    let runs = json_output(
        h.cli(
            &[
                "subscription",
                "runs",
                &item_id,
                "--workspace",
                DIAGNOSTIC_SPACE,
            ],
            &[],
        )
        .await,
    );
    assert_eq!(runs["runs"][0]["diagnosticLabel"], DIAGNOSTIC_LABEL);
    let status = json_output(h.cli(&["status-digest"], &[]).await);
    assert_eq!(
        status["subscriptions"][0]["lastDiagnosticLabel"],
        DIAGNOSTIC_LABEL
    );
    let summary = json_output(
        h.cli(
            &["subscription", "summary", "--workspace", DIAGNOSTIC_SPACE],
            &[],
        )
        .await,
    );
    assert_eq!(
        summary["subscriptions"][0]["last_diagnostic_label"],
        DIAGNOSTIC_LABEL
    );
    for output in [job, logs, runs, status, summary] {
        assert!(!output.to_string().contains("synthetic private detail"));
    }
    assert!(h.finish().await.is_none());
    fs::write(disk.join("verified"), DIAGNOSTIC_LABEL).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn route_subscription_cli_fails_closed_and_preserves_other_leases() {
    use weft_route::{AcquireRoute, CancellationToken, RouteSelection};
    let h = Harness::open().await;
    let lease = h
        .routes
        .acquire(
            AcquireRoute {
                plugin_id: "synthetic".into(),
                request_id: id(),
                attempt: 1,
                selection: RouteSelection::Direct,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let invalid = h
        .cli(
            &["routes", "subscribe", "alpha", "--direct"],
            b"https://synthetic-marker@feed.invalid/\n",
        )
        .await;
    let missing = h
        .cli(&["routes", "refresh", "alpha", "--direct"], &[])
        .await;
    let canary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = format!("https://{}/synthetic-marker", canary.local_addr().unwrap());
    let unavailable = tokio::select! { biased;
        _ = canary.accept() => panic!("unknown route fell back to direct"),
        result = h.cli(&["routes", "subscribe", "alpha", "--node", "missing"], link.as_bytes()) => result,
    };
    for rejected in [invalid, missing, unavailable] {
        assert!(!rejected.status.success());
        assert!(rejected.stdout.is_empty());
        let diagnostic = String::from_utf8_lossy(&rejected.stderr);
        assert!(diagnostic.contains("error_id="));
        assert!(!diagnostic.contains("synthetic-marker"));
    }
    assert!(!lease.cancellation().is_cancelled());
    let listing: RouteList =
        serde_json::from_value(json_output(h.cli(&["routes", "list"], &[]).await)).unwrap();
    assert_eq!(listing.active, 1);
    assert!(
        listing.subscriptions.is_empty() && listing.nodes.is_empty() && !listing.candidate_pending
    );
    lease.release_and_retire().await.unwrap();
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn inventory_rule_list_disable_delete_and_status_digest_cli_round_trip() {
    use trove_core::library::catalog::{
        SubscriptionConfig, SubscriptionFilters, SubscriptionKind, SubscriptionRoute,
    };
    use trove_management::account_inventory::{self as inv, PublicationRule, ReconciliationMode};

    let h = Harness::open().await;
    let node_id = h.platform.identity().await.unwrap();
    let account_id = uuid::Uuid::now_v7();
    let account_str = account_id.to_string();
    let space = "cli-inv-space";
    let library = Library::local(h.route_owner.clone(), space);
    library.catalog().initialize().await.unwrap();

    // Register account + ready credentials for an unregistered provider so we can persist a
    // mismatched rule directly and exercise the real CLI end-to-end (`account-inventory --stdin`
    // + `status-digest` + `status-digest --active`).
    let acc_mutation = json!({
        "commandId": id(),
        "expectedRevision": 0,
        "record": {
            "account": {
                "id": account_str,
                "provider": "provider.demo",
                "remoteId": "secret-remote-cli-id",
                "label": "Secret CLI Label",
                "enabled": true
            }
        }
    });
    let _ = json_output(
        h.cli(
            &["mutate"],
            serde_json::to_vec(&acc_mutation).unwrap().as_slice(),
        )
        .await,
    );
    let _ = json_output(
        h.cli(
            &[
                "credential",
                "put",
                &account_str,
                "--expected-revision",
                "0",
                "--command-id",
                &id(),
            ],
            br#"{"version":1,"credentials":{"cookie":"secret-cli-cookie"}}"#,
        )
        .await,
    );

    // Insert a persisted rule whose `last_pull == "collection_mismatch"` so status-digest
    // exposes the alert through both protobuf JSON and `--active` CLI formatting.
    let rule = PublicationRule {
        enabled: true,
        mode: ReconciliationMode::Conservative,
        workspace_id: space.into(),
        identity_namespace: "provider.demo:creator".into(),
        kind: SubscriptionKind::PublicIdentity,
        subscription: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: node_id,
            parent_item_id: None,
            account_ref: Some(account_str.clone()),
            initial_window: None,
        },
        paid_only: false,
        include_targets: Default::default(),
        exclude_targets: Default::default(),
        pull: None,
        auto_cancel: None,
    };
    {
        use sea_orm::{
            ConnectionTrait,
            sea_query::{Alias, Query},
        };
        let payload = serde_json::to_vec(&rule).unwrap();
        let insert = Query::insert()
            .into_table(Alias::new("trove_management_inventory_rule"))
            .columns([
                Alias::new("account_id"),
                Alias::new("collection"),
                Alias::new("revision"),
                Alias::new("next_pull_at_ms"),
                Alias::new("pull_command"),
                Alias::new("last_pull"),
                Alias::new("payload"),
            ])
            .values_panic([
                account_str.clone().into(),
                "legacy_collection".into(),
                1i64.into(),
                Option::<i64>::None.into(),
                Option::<String>::None.into(),
                Some(inv::COLLECTION_MISMATCH_STATUS.to_owned()).into(),
                payload.into(),
            ])
            .to_owned();
        h.platform.connection().execute(&insert).await.unwrap();
    }

    // 1. CLI `account-inventory --stdin` with `list_rules`.
    let list_req = serde_json::to_vec(&inv::Command {
        command_id: uuid::Uuid::now_v7(),
        action: inv::Action::ListRules {
            account_id: Some(account_id),
        },
    })
    .unwrap();
    let list_out = json_output(h.cli(&["account-inventory", "--stdin"], &list_req).await);
    assert_eq!(list_out["kind"], "rules");
    let rules = list_out["value"].as_array().unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0]["collection"], "legacy_collection");
    assert_eq!(rules[0]["provider_id"], "provider.demo");
    assert_eq!(rules[0]["plugin_registered"], false);
    assert_eq!(rules[0]["collection_supported"], false);
    assert_eq!(rules[0]["mismatch_reason"], "plugin_not_registered");
    assert_eq!(rules[0]["last_pull"], "collection_mismatch");

    // 2. CLI `status-digest` and `status-digest --active` expose the alert with ZERO private data.
    let full_digest = json_output(h.cli(&["status-digest"], &[]).await);
    let full_alerts = full_digest["inventoryRuleAlerts"].as_array().unwrap();
    assert_eq!(full_alerts.len(), 1);
    assert_eq!(full_alerts[0]["accountId"], account_str);
    assert_eq!(full_alerts[0]["providerId"], "provider.demo");
    assert_eq!(full_alerts[0]["collection"], "legacy_collection");
    assert_eq!(full_alerts[0]["enabled"], true);
    assert_eq!(full_alerts[0]["lastPull"], "collection_mismatch");
    assert_eq!(full_alerts[0]["reason"], "collection_mismatch");

    let active_digest = json_output(h.cli(&["status-digest", "--active"], &[]).await);
    let active_alerts = active_digest["inventory_rule_alerts"].as_array().unwrap();
    assert_eq!(active_alerts.len(), 1);
    assert_eq!(active_alerts[0]["collection"], "legacy_collection");
    assert_eq!(active_alerts[0]["reason"], "collection_mismatch");

    for payload in [&list_out, &full_digest, &active_digest] {
        let text = payload.to_string();
        assert!(!text.contains("secret-remote-cli-id"));
        assert!(!text.contains("Secret CLI Label"));
        assert!(!text.contains("secret-cli-cookie"));
    }

    // 3. CLI `set_rule` disables the mismatched rule even though the plugin is unregistered.
    let mut disabled = rule.clone();
    disabled.enabled = false;
    let disable_req = serde_json::to_vec(&inv::Command {
        command_id: uuid::Uuid::now_v7(),
        action: inv::Action::SetRule {
            account_id,
            collection: "legacy_collection".into(),
            expected_revision: 1,
            rule: Box::new(disabled),
        },
    })
    .unwrap();
    let disable_out = json_output(h.cli(&["account-inventory", "--stdin"], &disable_req).await);
    assert_eq!(disable_out["kind"], "rule");
    assert_eq!(disable_out["value"]["revision"], 2);
    assert_eq!(disable_out["value"]["rule"]["enabled"], false);

    // 4. CLI `delete_rule` removes the rule cleanly with matching revision.
    let delete_req = serde_json::to_vec(&inv::Command {
        command_id: uuid::Uuid::now_v7(),
        action: inv::Action::DeleteRule {
            account_id,
            collection: "legacy_collection".into(),
            expected_revision: 2,
        },
    })
    .unwrap();
    let delete_out = json_output(h.cli(&["account-inventory", "--stdin"], &delete_req).await);
    assert_eq!(delete_out["kind"], "rule_deleted");

    let list_after = json_output(
        h.cli(
            &["account-inventory", "--stdin"],
            &serde_json::to_vec(&inv::Command {
                command_id: uuid::Uuid::now_v7(),
                action: inv::Action::ListRules { account_id: None },
            })
            .unwrap(),
        )
        .await,
    );
    assert!(list_after["value"].as_array().unwrap().is_empty());

    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn media_feed_admin_is_local_explicit_and_calendar_only() {
    use tokio::io::AsyncReadExt;
    use trove_management::media_schedule::{ImportState, LocalRss, MediaSchedule, RssScope};

    let h = Harness::open().await;
    let local = rpc::connect(&h.socket).await.unwrap();
    for header in ["x-weft-remote", "x-weft-pair"] {
        let error = local
            .media_feed_admin_with_options(
                MediaFeedAdminInput::default(),
                connectrpc::client::CallOptions::default().with_header(header, "forwarded"),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
    }
    drop(local);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let source = |action: &str| {
        json!({
            "workspace_id": "media", "action": action, "title":"Series",
            "url":format!("{origin}/private-marker")
        })
    };
    let feed = |input: Value| {
        let h = &h;
        async move {
            let out = h
                .cli(
                    &["media-feed", "--stdin"],
                    &serde_json::to_vec(&input).unwrap(),
                )
                .await;
            for data in [&out.stdout, &out.stderr] {
                let text = String::from_utf8_lossy(data);
                assert!(!text.contains("private-marker") && !text.contains("Series"));
            }
            out
        }
    };
    let store = &h.management.store;
    let mut invalid = source("preview");
    invalid["url"] = json!("https://private-marker:@feed.invalid/rss");
    assert!(!feed(invalid).await.status.success());
    let mut invalid = source("approve");
    invalid["automatic"] = json!(true);
    assert!(!feed(invalid).await.status.success());
    let preview = json_output(feed(source("preview")).await);
    assert_eq!(preview["origin"], origin);
    assert_eq!(preview["scope"], "all_episodes_on_request");
    assert!(LocalRss::list(store, "media").await.unwrap().is_empty());

    let approved = json_output(feed(source("approve")).await);
    let id = approved["subscription"].as_str().unwrap();
    let by_id = |action: &str| json!({"action":action,"workspace_id":"media","subscription":id});
    let sources = LocalRss::list(store, "media").await.unwrap();
    assert_eq!(sources.len(), 1);
    assert!(sources[0].can_check);
    assert_eq!(
        sources[0].series,
        trove_management::media_schedule::Scope::All
    );
    assert!(sources[0].next_poll_ms.is_none() && sources[0].calendar.is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );

    let respond = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![];
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"GET /private-marker "));
        let body = format!(
            r#"<rss><channel><item><guid>release</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="5000" url="{origin}/video.mp4"/></item></channel></rss>"#
        );
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    };
    let (refresh, served) = tokio::join!(
        feed(by_id("refresh")),
        tokio::time::timeout(Duration::from_secs(10), respond)
    );
    served.unwrap();
    assert_eq!(json_output(refresh)["subscription"], id);
    let candidates = || MediaSchedule::import_candidates(store, "media");
    let rows = candidates().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, ImportState::Available);
    assert_eq!(rows[0].subscription, id);
    assert_eq!(
        json_output(feed(by_id("disable")).await)["action"],
        "disable"
    );
    assert!(!feed(source("approve")).await.status.success());
    assert!(candidates().await.unwrap().is_empty());
    assert!(!feed(by_id("refresh")).await.status.success());
    assert_eq!(json_output(feed(by_id("enable")).await)["action"], "enable");
    assert_eq!(candidates().await.unwrap().len(), 1);

    let schedule = MediaSchedule::open(store, "media", id).await.unwrap();
    schedule.set_rss_scope(RssScope::Paused).await.unwrap();
    assert!(!feed(source("approve")).await.status.success());
    assert!(!feed(by_id("enable")).await.status.success());
    assert!(!LocalRss::list(store, "media").await.unwrap()[0].can_check);
    schedule.set_rss_scope(RssScope::All).await.unwrap();
    schedule.set_rss_automatic(true).await.unwrap();
    drop(schedule);
    for action in ["enable", "disable", "refresh"] {
        assert!(!feed(by_id(action)).await.status.success());
    }
    assert!(!feed(source("approve")).await.status.success());
    assert!(
        LocalRss::list(store, "media").await.unwrap()[0]
            .next_poll_ms
            .is_some()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    assert!(h.finish().await.is_none());
}

#[path = "media_directory.rs"]
mod media_directory;
#[path = "media_schedule.rs"]
mod media_schedule;
#[path = "media_sources.rs"]
mod media_sources;
