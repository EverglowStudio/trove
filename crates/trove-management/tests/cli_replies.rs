#![cfg(unix)]

use buffa::{ExtensionSet, Message, UnknownField, UnknownFieldData};
use hyper::{Request, Response, body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    process::{Output, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{io::AsyncWriteExt, net::UnixListener, process::Command};
use trove_integration_protocol as wire;
use trove_management::api::*;

const ID: &str = "01900000-0000-7000-8000-000000000001";

// Replay the bytes a Connect peer sent. The peer accepts every request, including
// Select, so rejection before any RPC can be distinguished from a server error.
async fn replay(args: &[&str], input: Value, reply: &impl Message) -> (Output, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("management.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let body = hyper::body::Bytes::from(reply.encode_to_vec());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let serve = async {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let calls = Arc::clone(&calls);
            let bytes = body.clone();
            let handler = service_fn(move |request: Request<Incoming>| {
                calls.lock().unwrap().push(request.uri().path().to_owned());
                let response = Response::builder()
                    .header("content-type", "application/proto")
                    .body(connectrpc::ConnectRpcBody::Full(bytes.clone().into()))
                    .unwrap();
                async { Ok::<_, Infallible>(response) }
            });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), handler)
                .await;
        }
    };
    let mut cli = Command::new(env!("CARGO_BIN_EXE_trove"))
        .arg("--socket")
        .arg(socket)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    cli.stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&input).unwrap())
        .await
        .unwrap();
    let output = tokio::select! {
        _ = serve => unreachable!(),
        output = tokio::time::timeout(Duration::from_secs(10), cli.wait_with_output()) => output.unwrap().unwrap(),
    };
    (output, calls.lock().unwrap().clone())
}

fn rejected(output: &Output) {
    assert!(!output.status.success());
    assert!(
        output.stdout.is_empty(),
        "{:?}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(!output.stderr.is_empty());
}

async fn rejected_reply(args: &[&str], reply: &impl Message) {
    let (output, calls) = replay(args, Value::Null, reply).await;
    assert_eq!(calls.len(), 1);
    rejected(&output);
}

async fn roundtrip(args: &[&str], input: Value, reply: &(impl Message + serde::Serialize)) {
    let (output, calls) = replay(args, input, reply).await;
    assert_eq!(calls.len(), 1);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        serde_json::to_value(reply).unwrap()
    );
}

#[tokio::test]
async fn incomplete_record_pages_never_emit_a_cursor() {
    let account = Record {
        value: Some(record::Value::Account(Box::new(Account {
            id: ID.into(),
            provider: "fixture".into(),
            remote_id: "user".into(),
            label: "user".into(),
            ..Default::default()
        }))),
        ..Default::default()
    };
    let source = Record {
        value: Some(record::Value::Source(Box::new(Source {
            id: uuid::Uuid::now_v7().to_string(),
            workspace_id: "space".into(),
            provider: "fixture".into(),
            remote_id: "item".into(),
            label: "item".into(),
            entry_name: "item".into(),
            execution_node_id: "node".into(),
            ..Default::default()
        }))),
        ..Default::default()
    };
    let change = |record| Change {
        mutation: Some(Mutation {
            record: Some(record).into(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    for tag in [4, 5] {
        let mut old = Record::default();
        old.unknown_fields_mut().push(UnknownField {
            number: tag,
            data: UnknownFieldData::LengthDelimited(vec![]),
        });
        rejected_reply(&["get", "account", ID], &old).await;
        let mut combined = source.clone();
        *combined.unknown_fields_mut() = old.unknown_fields().clone();
        rejected_reply(
            &[
                "lookup",
                "source",
                "fixture",
                "item",
                "--workspace",
                "space",
            ],
            &combined,
        )
        .await;
        let mixed = Records {
            records: vec![source.clone(), old.clone()],
            next: ID.into(),
            ..Default::default()
        };
        rejected_reply(&["list", "source"], &mixed).await;
        let mixed = Changes {
            changes: vec![change(source.clone()), change(old)],
            next: 42,
            ..Default::default()
        };
        rejected_reply(&["changes"], &mixed).await;
    }
    for args in [
        &["get", "subscription", ID][..],
        &["list", "association"][..],
    ] {
        let (out, calls) = replay(args, Value::Null, &Records::default()).await;
        rejected(&out);
        assert!(calls.is_empty());
    }
    let page = Records {
        records: vec![source.clone()],
        next: ID.into(),
        ..Default::default()
    };
    roundtrip(&["list", "source"], Value::Null, &page).await;
    roundtrip(&["get", "account", ID], Value::Null, &account).await;
    roundtrip(&["list", "account"], Value::Null, &Records::default()).await;
    let changes = Changes {
        changes: vec![change(account)],
        next: 42,
        ..Default::default()
    };
    roundtrip(&["changes"], Value::Null, &changes).await;
    let empty = Changes {
        next: 17,
        ..Default::default()
    };
    roundtrip(&["changes"], Value::Null, &empty).await;
    let receipt = Receipt {
        record: Some(source.clone()).into(),
        duplicate: true,
        sequence: 1,
        command_id: ID.into(),
        ..Default::default()
    };
    let input = json!({"commandId":ID,"record":source});
    roundtrip(&["mutate"], input, &receipt).await;
}

fn select(binding: wire::FrozenBinding) -> ExternalSelect {
    let scope = wire::binding_digest(&binding).unwrap();
    let format = binding.state_format.clone();
    let selected = wire::TypedRef {
        format: format.clone(),
        key: "item".into(),
    };
    let origin = wire::MaterialOrigin {
        provider: binding.provider.clone(),
        source: binding.source.clone(),
        account: binding.account.clone(),
        selection_id: uuid::Uuid::now_v7(),
    };
    let material = wire::Material::new(
        format.clone(),
        wire::material_origin_scope(&origin).unwrap(),
        b"selection".to_vec(),
    )
    .unwrap();
    ExternalSelect {
        command_id: ID.into(),
        operation: Some(
            wire::OperationRef {
                id: uuid::Uuid::now_v7(),
                key: selected.clone(),
            }
            .into(),
        )
        .into(),
        execution: Some(
            wire::Execution {
                source: wire::StatePart::new(format.clone(), scope, b"item".to_vec()).unwrap(),
                selection: wire::StatePart::new(format, scope, b"selection".to_vec()).unwrap(),
                binding,
            }
            .into(),
        )
        .into(),
        selection: Some(
            wire::SelectedMaterial {
                origin,
                selected,
                material,
            }
            .into(),
        )
        .into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn select_rejects_old_bindings_before_rpc_and_operation_pages_fail_whole() {
    let reference = || wire::RecordRef {
        id: uuid::Uuid::now_v7(),
        revision: 1,
    };
    let format = wire::Format {
        name: "fixture.v1".into(),
        version: 1,
    };
    let binding = wire::FrozenBinding {
        workspace_id: "fixture".into(),
        node_id: "node".into(),
        provider: wire::ProviderIdentity {
            provider_id: "fixture".into(),
            artifact: "v1".into(),
        },
        source: reference(),
        account: reference(),
        credential_revision: 1,
        remote_account: Some(wire::RemoteAccount {
            reference: wire::TypedRef {
                format: format.clone(),
                key: "user".into(),
            },
            revision: 1,
        }),
        subscription: None,
        association: None,
        capability: wire::Capability::ExternalOperation,
        capability_version: 1,
        selection_digest: wire::digest_bytes(b"selection"),
        identity_format: format.clone(),
        state_format: format,
    };
    let receipt = |request: &ExternalSelect| ExternalReceipt {
        command_id: request.command_id.clone(),
        binding: request.execution.binding.clone(),
        operation: request.operation.clone(),
        selection: request.selection.clone(),
        state: ExternalState::EXTERNAL_STATE_SELECTED.into(),
        revision: 1,
        ..Default::default()
    };
    let current = select(binding.clone());
    let good = receipt(&current);
    for (subscription, association) in [(Some(reference()), None), (None, Some(reference()))] {
        let legacy = select(wire::FrozenBinding {
            subscription,
            association,
            ..binding.clone()
        });
        let (output, calls) = replay(
            &["operation", "select"],
            serde_json::to_value(&legacy).unwrap(),
            &good,
        )
        .await;
        rejected(&output);
        assert!(calls.is_empty(), "unexpected RPCs: {calls:?}");
        let old = receipt(&legacy);
        rejected_reply(&["operation", "get", ID], &old).await;
        let page = ExternalOperations {
            operations: vec![good.clone(), old],
            next: Some(ID.into()),
            ..Default::default()
        };
        rejected_reply(&["operation", "list", ID], &page).await;
    }
    roundtrip(
        &["operation", "select"],
        serde_json::to_value(&current).unwrap(),
        &good,
    )
    .await;
    roundtrip(&["operation", "get", ID], Value::Null, &good).await;
    roundtrip(
        &["operation", "list", ID],
        Value::Null,
        &ExternalOperations::default(),
    )
    .await;
}
