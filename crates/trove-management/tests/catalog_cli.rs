#![cfg(unix)]

use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{io::AsyncWriteExt, process::Command};
use trove_core::library::{
    Library,
    catalog::*,
    views::{ResultUnit, presets, saved::CREATED_VIEW},
};
use weft_core::{CancellationToken, client::Client, service::Owner};

async fn cli_bytes(socket: &Path, args: &[&str], input: Option<Vec<u8>>) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_trove"))
        .args([
            "--socket",
            socket.to_str().unwrap(),
            "catalog",
            "--workspace",
            "cli-catalog",
        ])
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    if let Some(bytes) = input {
        stdin.write_all(&bytes).await.unwrap();
    }
    drop(stdin);
    tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .unwrap()
        .unwrap()
}

async fn cli_output(socket: &Path, args: &[&str], input: Option<Value>) -> Output {
    cli_bytes(
        socket,
        args,
        input.map(|value| serde_json::to_vec(&value).unwrap()),
    )
    .await
}

async fn cli(socket: &Path, args: &[&str], input: Option<Value>) -> Value {
    let output = cli_output(socket, args, input).await;
    assert!(
        output.status.success(),
        "catalog CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_trove_cli_runs_catalog_over_the_platform_connect_transport() {
    let directory = tempfile::tempdir_in("/tmp").unwrap();
    let database = format!("sqlite:{}", directory.path().join("catalog.db").display());
    let owner = Owner::open(&database).await.unwrap();
    let socket = directory.path().join("platform.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(weft_core::server::serve_unix(
        listener,
        owner.clone(),
        stop.clone(),
    ));
    // There is deliberately no Management service on this real platform endpoint.
    assert_eq!(
        cli(&socket, &["init"], None).await["receipt"]["durable"],
        true
    );
    let definitions = cli(&socket, &["views"], None).await;
    assert_eq!(
        definitions,
        json!([
            presets::native(),
            presets::date_type(),
            presets::similar_media()
        ])
    );
    let date = cli(&socket, &["view-open", presets::DATE_TYPE_VIEW], None).await;
    let saved = cli(
        &socket,
        &[
            "view-save",
            presets::DATE_TYPE_VIEW,
            "--command-id",
            "cli-date-view",
        ],
        None,
    )
    .await;
    let item = saved["created_items"][CREATED_VIEW].as_str().unwrap();
    let catalog_library = Library::new(Client::direct(owner.clone()), "cli-catalog");
    let plan = catalog_library
        .saved_views()
        .open(item.into())
        .await
        .unwrap();
    assert_eq!(plan.definition.identity, presets::date_type().identity);
    assert_eq!(plan.matching.result_unit, ResultUnit::Artifact);
    assert_eq!(
        date["definition"],
        serde_json::to_value(plan.definition).unwrap()
    );
    let opened = cli(&socket, &["view-open", "trove:native"], None).await;
    let request = json!({ "view": {"id":"trove:native","version":1}, "directory":opened["root"],
        "generation":opened["generation"], "after":"", "limit":2 });
    let first_view_page = cli(&socket, &["view-page"], Some(request.clone())).await;
    assert_eq!(first_view_page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(first_view_page["read_only"], true);
    assert_eq!(first_view_page["has_more"], false);
    let entry = &first_view_page["entries"][0];
    assert_eq!(entry["name"], "local");
    let lookup = cli(&socket, &["view-lookup"], Some(json!({
        "view":request["view"], "directory":request["directory"], "generation":request["generation"], "name":entry["name"]
    }))).await;
    assert_eq!(lookup["entry"], *entry);
    let mut invalid = request.clone();
    invalid["limit"] = json!(129);
    assert!(
        !cli_output(&socket, &["view-page"], Some(invalid))
            .await
            .status
            .success()
    );
    let mut invalid = request;
    invalid["filter"] = json!({});
    assert!(
        !cli_output(&socket, &["view-page"], Some(invalid))
            .await
            .status
            .success()
    );
    let mut ids = Vec::new();
    for (kind, name) in [
        (PUBLIC_IDENTITY_TYPE, "account"),
        (WORK_TYPE, "work"),
        (TAG_TYPE, "tag"),
        (TAG_TYPE, "other-tag"),
        (WORK_TYPE, "second"),
        (WORK_TYPE, "one-tag"),
    ] {
        let input =
            json!({"type_id":kind,"title":name,"external_id":{"namespace":"site","value":name}});
        let result = cli(
            &socket,
            &["create", "--command-id", name],
            Some(input.clone()),
        )
        .await;
        ids.push(
            result["created_items"]["record"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
        let repeat = cli(&socket, &["create", "--command-id", name], Some(input)).await;
        assert_eq!(repeat["receipt"]["duplicate"], true);
        assert_eq!(repeat["created_items"], result["created_items"]);
    }
    for work in [1, 4, 5] {
        for origin in ["site-a", "site-b"] {
            for (relation, source, target, role) in [
                (AUTHORED_RELATION, &ids[0], &ids[work], Some("author")),
                (WORK_TAG_RELATION, &ids[work], &ids[2], None),
            ] {
                cli(
                    &socket,
                    &[
                        "link",
                        "--command-id",
                        &format!("{relation}-{work}-{origin}"),
                    ],
                    Some(json!({
                        "relation":relation,"source":source,"target":target,
                        "assertion":{"source":origin,"confirmed":origin == "site-b","role":role}
                    })),
                )
                .await;
            }
        }
        if work == 5 {
            continue;
        }
        cli(
            &socket,
            &["link", "--command-id", &format!("other-tag-{work}")],
            Some(json!({
                "relation":WORK_TAG_RELATION,"source":ids[work],"target":ids[3],
                "assertion":{"source":"curation","confirmed":true,"role":null}
            })),
        )
        .await;
    }
    let found = cli(
        &socket,
        &["lookup", "site", "account", "--limit", "1"],
        None,
    )
    .await;
    assert_eq!(found["entries"][0]["item"]["id"], ids[0]);
    let works = cli(
        &socket,
        &[
            "author-works",
            &ids[0],
            "--role",
            "author",
            "--limit",
            "128",
        ],
        None,
    )
    .await;
    let mut expected_ids = vec![ids[1].clone(), ids[4].clone(), ids[5].clone()];
    expected_ids.sort();
    assert_eq!(
        works["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["item"]["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        expected_ids
    );
    assert!(
        works["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["edge"].is_null())
    );
    assert_eq!(works["has_more"], false);
    let tagged = cli(&socket, &["tag-works", &ids[2], "--limit", "128"], None).await;
    assert_eq!(tagged["entries"], works["entries"]);
    assert_eq!(tagged["has_more"], false);

    let combined = json!({
        "scope":{"kind":"all"},
        "predicate":{"kind":"and","predicates":[
            {"kind":"relation","filter":{
                "relation":AUTHORED_RELATION,"direction":"incoming",
                "targets":[ids[0]],"mode":"any",
                "edge_predicate":{"kind":"filter","filter":{"types":[],"properties":[
                    {"path":[ROLE_PROPERTY],"operator":"eq","value":{"kind":"string","value":"author"}},
                    {"path":[CONFIRMED_PROPERTY],"operator":"eq","value":{"kind":"bool","value":true}}
                ]}}
            }},
            {"kind":"relation","filter":{
                "relation":WORK_TAG_RELATION,"direction":"outgoing",
                "targets":[ids[2],ids[3],ids[2]],"mode":"all",
                "edge_predicate":{"kind":"and","predicates":[]}
            }}
        ]},
        "order":[{"kind":"title","direction":"asc"}]
    });
    let first = cli(&socket, &["works", "--limit", "1"], Some(combined.clone())).await;
    assert_eq!(first["entries"].as_array().unwrap().len(), 1);
    assert_eq!(first["entries"][0]["item"]["id"], ids[4]);
    assert!(first["entries"][0]["edge"].is_null());
    assert_eq!(first["has_more"], true);
    let second = cli(
        &socket,
        &[
            "works",
            "--after",
            first["through"].as_str().unwrap(),
            "--limit",
            "128",
        ],
        Some(combined.clone()),
    )
    .await;
    assert_eq!(second["entries"].as_array().unwrap().len(), 1);
    assert_eq!(second["entries"][0]["item"]["id"], ids[1]);
    assert!(second["entries"][0]["edge"].is_null());
    assert_eq!(second["has_more"], false);

    let assertion_query = json!({
        "scope":{"kind":"children","parent":ids[0],"relation":AUTHORED_RELATION},
        "predicate":{"kind":"filter","filter":{"types":[WORK_TYPE],"properties":[]}},
        "order":[]
    });
    let assertions = cli(
        &socket,
        &["query", "--limit", "128"],
        Some(assertion_query.clone()),
    )
    .await;
    assert_eq!(assertions["entries"].as_array().unwrap().len(), 6);
    assert!(
        assertions["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["edge"]["id"].is_string())
    );
    let mut selected = assertion_query.clone();
    selected["predicate"] = json!({"kind":"and","predicates":[
        assertion_query["predicate"].clone(),
        {"kind":"scope_edge","predicate":{"kind":"filter","filter":{
            "types":[],"properties":[
                {"path":[SOURCE_PROPERTY],"operator":"eq","value":{"kind":"string","value":"site-a"}},
                {"path":[CONFIRMED_PROPERTY],"operator":"eq","value":{"kind":"bool","value":true}}
            ]
        }}}
    ]});
    assert_eq!(
        cli(&socket, &["query"], Some(selected.clone())).await["entries"],
        json!([])
    );
    selected["predicate"]["predicates"][1]["predicate"]["filter"]["properties"][0]["value"]["value"] =
        json!("site-b");
    assert_eq!(
        cli(&socket, &["query"], Some(selected)).await["entries"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let mut reverse_query = assertion_query.clone();
    reverse_query["scope"] = json!({"kind":"parents","child":ids[2],"relation":WORK_TAG_RELATION});
    let reverse = cli(
        &socket,
        &["query", "--limit", "128"],
        Some(reverse_query.clone()),
    )
    .await;
    assert_eq!(reverse["entries"].as_array().unwrap().len(), 6);
    assert!(
        reverse["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["edge"]["id"].is_string())
    );

    // The CLI consumes the strict DTO without filling new fields or accepting unknown fields.
    for command in ["query", "works"] {
        let mut padded = vec![b' '; 1024 * 1024 + 1];
        padded.extend(serde_json::to_vec(&combined).unwrap());
        let accepted = cli_bytes(&socket, &[command], Some(padded)).await;
        assert!(
            accepted.status.success(),
            "{}",
            String::from_utf8_lossy(&accepted.stderr)
        );
        let failed = cli_bytes(&socket, &[command], Some(vec![b' '; 4 * 1024 * 1024 + 1])).await;
        assert!(!failed.status.success());
        assert!(failed.stdout.is_empty());
        assert!(String::from_utf8_lossy(&failed.stderr).contains("stdin 超出输入预算"));
        for field in ["scope", "predicate", "order"] {
            let mut missing = combined.clone();
            missing.as_object_mut().unwrap().remove(field);
            let failed = cli_output(&socket, &[command], Some(missing)).await;
            assert!(!failed.status.success());
            assert!(failed.stdout.is_empty());
            assert!(!failed.stderr.is_empty());
        }
        let mut unknown = combined.clone();
        unknown["unknown"] = json!(true);
        assert!(
            !cli_output(&socket, &[command], Some(unknown))
                .await
                .status
                .success()
        );
        for field in ["filter", "edge_filter", "relations"] {
            let mut legacy = combined.clone();
            legacy[field] = json!([]);
            assert!(
                !cli_output(&socket, &[command], Some(legacy))
                    .await
                    .status
                    .success()
            );
        }
        let mut legacy_relation = combined.clone();
        legacy_relation["predicate"]["predicates"][0]["filter"]["edge_filter"] =
            json!({"types":[],"properties":[]});
        assert!(
            !cli_output(&socket, &[command], Some(legacy_relation))
                .await
                .status
                .success()
        );
        for order in [
            json!({"kind":"title","direction":"asc"}),
            json!([{"kind":"scope_default"}]),
        ] {
            let mut legacy = combined.clone();
            legacy["order"] = order;
            assert!(
                !cli_output(&socket, &[command], Some(legacy))
                    .await
                    .status
                    .success()
            );
        }
    }
    for occurrence in [assertion_query, reverse_query] {
        assert!(
            !cli_output(&socket, &["works"], Some(occurrence))
                .await
                .status
                .success()
        );
    }
    let mut changed = combined.clone();
    changed["order"] = json!([{"kind":"shuffle","seed":u64::MAX}]);
    let failed = cli_output(
        &socket,
        &["works", "--after", first["through"].as_str().unwrap()],
        Some(changed.clone()),
    )
    .await;
    assert!(!failed.status.success());
    let shuffled = cli(&socket, &["works"], Some(changed.clone())).await;
    assert_eq!(shuffled, cli(&socket, &["works"], Some(changed)).await);
    assert_eq!(shuffled["entries"].as_array().unwrap().len(), 2);
    assert_eq!(cli(&socket, &["issues"], None).await["entries"], json!([]));
    let library = Library::new(Client::direct(owner.clone()), "cli-catalog");
    assert!(
        library
            .children(None, String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    stop.cancel();
    server.await.unwrap().unwrap();
    owner.close().await.unwrap();
    let reopened = Owner::open(&database).await.unwrap();
    let library = Library::new(Client::direct(reopened.clone()), "cli-catalog");
    assert_eq!(
        library
            .catalog()
            .get(ids[0].clone())
            .await
            .unwrap()
            .summary
            .title,
        "account"
    );
    let recovered = library
        .catalog()
        .works_by_tag(ids[2].clone(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(
        recovered
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>(),
        expected_ids
    );
    assert!(recovered.entries.iter().all(|entry| entry.edge.is_none()));
    let recovered_combination = library
        .catalog()
        .works(
            serde_json::from_value(combined).unwrap(),
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(
        recovered_combination
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>(),
        vec![ids[4].clone(), ids[1].clone()]
    );
    reopened.close().await.unwrap();
}
