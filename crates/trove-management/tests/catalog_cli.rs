#![cfg(unix)]

use serde_json::{Value, json};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{io::AsyncWriteExt, process::Command};
use trove_core::library::{Library, catalog::*};
use weft_core::{CancellationToken, client::Client, service::Owner};

async fn cli(socket: &Path, args: &[&str], input: Option<Value>) -> Value {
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
    if let Some(value) = input {
        stdin
            .write_all(&serde_json::to_vec(&value).unwrap())
            .await
            .unwrap();
    }
    drop(stdin);
    let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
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
    let mut ids = Vec::new();
    for (kind, name) in [
        (PUBLIC_IDENTITY_TYPE, "account"),
        (WORK_TYPE, "work"),
        (TAG_TYPE, "tag"),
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
    for (command, relation, source, target, role) in [
        (
            "authored",
            AUTHORED_RELATION,
            &ids[0],
            &ids[1],
            Some("author"),
        ),
        ("tagged", WORK_TAG_RELATION, &ids[1], &ids[2], None),
    ] {
        cli(
            &socket,
            &["link", "--command-id", command],
            Some(json!({
                "relation":relation,"source":source,"target":target,
                "assertion":{"source":"public-site","confirmed":true,"role":role}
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
        &["author-works", &ids[0], "--role", "author", "--limit", "1"],
        None,
    )
    .await;
    assert_eq!(works["entries"][0]["item"]["id"], ids[1]);
    let tagged = cli(&socket, &["tag-works", &ids[2], "--limit", "1"], None).await;
    assert_eq!(tagged["entries"][0]["item"]["id"], ids[1]);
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
    assert_eq!(
        library
            .catalog()
            .works_by_tag(ids[2].clone(), String::new(), 128)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        ids[1]
    );
    reopened.close().await.unwrap();
}
