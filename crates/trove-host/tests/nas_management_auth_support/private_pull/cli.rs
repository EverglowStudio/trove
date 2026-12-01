use super::*;
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::process::{Output, Stdio};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    time::timeout,
};

async fn start(node: Option<&Node>, action: &str, options: &[&str], input: &Value) -> Child {
    let mut command =
        Command::new(std::env::var_os("TROVE_TEST_PULL_CLI").expect("path to the built trove CLI"));
    if let Some(node) = node {
        command.arg("--socket").arg(&node.socket);
    }
    let mut child = command
        .args(["credential", "private", action])
        .args(options)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(input).unwrap())
        .await
        .unwrap();
    child
}

async fn finish(child: Child) -> Output {
    timeout(WAIT, child.wait_with_output())
        .await
        .unwrap()
        .unwrap()
}

fn success(output: Output) -> Value {
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

fn failure(output: Output, code: &str) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stderr).unwrap(),
        json!({"state":"failed","code":code})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "set TROVE_TEST_PULL_CLI to the matching trove-management binary"]
async fn sync_watch_and_issuer_ack_use_real_local_sockets() {
    let source = Node::open(None, "source-lab").await;
    let dest = Node::open(None, "receiver-lab").await;
    let peer = Peer::start(&source).await;
    dest.management
        .store
        .attach_private_pull_source(source.owner.identity(), &peer.client)
        .unwrap();
    let input = enrollment(&source, &dest).await;
    let accept = json!({"account_pull_only": input});
    let admission = success(finish(start(Some(&dest), "accept", &[], &accept).await).await);
    assert_eq!(
        admission,
        json!({"binding_id":input.binding_id,"binding_revision":1,"account_revision":1})
    );

    let mut config = serde_json::to_value(key(&input)).unwrap();
    config["management_socket"] = json!(dest.socket);
    let first = success(finish(start(None, "sync", &[], &config).await).await);
    let replay = pull(&dest, &input).await.unwrap();
    assert_eq!(replay.confirmed, 0);
    assert_eq!(
        first,
        json!({"state":"confirmed","confirmed":1,"through":replay.through,"applied":replay.applied})
    );
    evidence(&source, &dest, &input, &replay).await;
    let request = serde_json::to_value(&input.issuance.request).unwrap();
    let ack = success(finish(start(Some(&source), "ack-status", &[], &request).await).await);
    assert_eq!(ack["owner"], source.owner.identity());
    assert_eq!(ack["progress"]["status"], "synced");
    assert_eq!(
        ack["progress"]["acknowledged"],
        json!({"epoch":first["applied"]["epoch"],"position":first["applied"]["position"]})
    );
    assert_eq!(
        ack["progress"]["acknowledged_digest"],
        first["applied"]["digest"]
    );

    let mut watch = start(None, "sync", &["--input", "-", "--watch"], &config).await;
    let mut lines = BufReader::new(watch.stdout.take().unwrap()).lines();
    let line = timeout(WAIT, lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap(),
        json!({"state":"idle","confirmed":0,
        "through":replay.through,"applied":replay.applied})
    );
    let issuing = rpc::connect(&source.socket).await.unwrap();
    issuing
        .put_credential(CredentialWrite {
            account_id: input.account.account_id.clone(),
            command_id: id(),
            expected_revision: 1,
            context_json: br#"{"credentials":{"synthetic":"changed"}}"#.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    // A poll already in flight can legitimately report the previous state.
    let updated = timeout(WAIT, async {
        loop {
            let row: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if row["state"] == "confirmed" {
                break row;
            }
            assert_eq!(row["state"], "idle");
        }
    })
    .await
    .unwrap();
    assert_eq!(updated["confirmed"], 1);
    assert_ne!(updated["applied"]["digest"], first["applied"]["digest"]);
    assert_eq!(updated["applied"]["position"], 2);
    kill(
        Pid::from_raw(watch.id().unwrap().try_into().unwrap()),
        Signal::SIGTERM,
    )
    .unwrap();
    failure(finish(watch).await, "interrupted");

    issuing
        .revoke_private_grant(PrivateGrantKey {
            grant_id: input.issuance.receipt.grant_id,
            ..Default::default()
        })
        .await
        .unwrap();
    failure(
        finish(start(None, "sync", &[], &config).await).await,
        "permission_denied",
    );
    config["token"] = json!("synthetic-must-never-be-echoed");
    failure(
        finish(start(None, "sync", &[], &config).await).await,
        "invalid_input",
    );
    drop(issuing);
    peer.close().await;
    dest.close().await;
    source.close().await;
}
