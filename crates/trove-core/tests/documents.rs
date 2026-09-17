#![cfg(not(target_arch = "wasm32"))]

use futures::{Stream, StreamExt};
use std::time::Duration;
use trove_core::{DocumentKey, DocumentSession, DocumentUiOutcome, DocumentUiState, UiPhase};
use weft_core::{client::Client, proto::weft::documents::v1::EditRequest, service::Owner};

fn key(app: &str, workspace: &str) -> DocumentKey {
    DocumentKey {
        app_id: app.into(),
        workspace_id: workspace.into(),
        document_id: "shared.md".into(),
        ..Default::default()
    }
}

async fn until(
    session: &DocumentSession,
    predicate: impl Fn(&DocumentUiState) -> bool,
) -> DocumentUiState {
    tokio::time::timeout(Duration::from_secs(5), async {
        let states = session.states();
        futures::pin_mut!(states);
        while let Some(state) = states.next().await {
            if predicate(&state) {
                return state;
            }
        }
        panic!("document stream ended before the expected state");
    })
    .await
    .expect("timed out waiting for document state")
}

async fn ready(session: &DocumentSession) -> DocumentUiState {
    until(session, |state| state.phase == UiPhase::Ready).await
}

#[tokio::test]
async fn fixed_app_isolates_same_document_and_command_ids() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let session =
        DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
            .await
            .unwrap();
    let initial = ready(&session).await;
    assert_eq!(initial.key.app_id, "trove");
    assert_eq!(initial.key.workspace_id, "shared-space");
    assert_eq!(initial.key.document_id, "shared.md");

    let other_key = key("aster", "shared-space");
    let other_version = client.doc_query(other_key.clone()).await.unwrap().version;
    client
        .doc_edit(EditRequest {
            key: Some(other_key.clone()).into(),
            command_id: "same-command".into(),
            expected_version: other_version,
            title: "Other product".into(),
            text: "Other content".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    session
        .edit(
            "same-command".into(),
            "Trove".into(),
            "Product content".into(),
        )
        .await
        .unwrap();

    let own = client
        .doc_query(key("trove", "shared-space"))
        .await
        .unwrap();
    assert_eq!(own.title, "Trove");
    assert_eq!(own.text, "Product content");
    assert_eq!(
        client.doc_query(other_key).await.unwrap().text,
        "Other content"
    );
    let state = until(&session, |s| s.outcome == DocumentUiOutcome::Acknowledged).await;
    assert!(state.last_ack.as_ref().unwrap().durable);
    assert!(state.last_ack.as_ref().unwrap().applied);
    assert!(!state.last_ack.as_ref().unwrap().duplicate);

    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn workspaces_isolate_same_document_and_command_ids() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let first = DocumentSession::create(client.clone(), "first-space".into(), "shared.md".into())
        .await
        .unwrap();
    let second = DocumentSession::create(client.clone(), "second-space".into(), "shared.md".into())
        .await
        .unwrap();
    ready(&first).await;
    ready(&second).await;
    first
        .edit("same-command".into(), "First".into(), "One".into())
        .await
        .unwrap();
    second
        .edit("same-command".into(), "Second".into(), "Two".into())
        .await
        .unwrap();
    assert_eq!(
        client
            .doc_query(key("trove", "first-space"))
            .await
            .unwrap()
            .text,
        "One"
    );
    assert_eq!(
        client
            .doc_query(key("trove", "second-space"))
            .await
            .unwrap()
            .text,
        "Two"
    );
    first.close().await.unwrap();
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn document_recovers_after_reopening_sqlite() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("product.db").display());
    let owner = Owner::open(&database).await.unwrap();
    let client = Client::direct(owner.clone());
    let session =
        DocumentSession::create(client.clone(), "persisted-space".into(), "shared.md".into())
            .await
            .unwrap();
    ready(&session).await;
    session
        .edit(
            "persist".into(),
            "Saved title".into(),
            "Saved body 🦀".into(),
        )
        .await
        .unwrap();
    let saved = client
        .doc_query(key("trove", "persisted-space"))
        .await
        .unwrap();
    session.close().await.unwrap();
    drop(session);
    client.close().await;
    drop(client);
    owner.close().await.unwrap();
    drop(owner);

    let owner = Owner::open(&database).await.unwrap();
    let client = Client::direct(owner.clone());
    let restored =
        DocumentSession::create(client.clone(), "persisted-space".into(), "shared.md".into())
            .await
            .unwrap();
    let state = ready(&restored).await;
    assert_eq!(state.key.app_id, "trove");
    assert_eq!(state.outcome, DocumentUiOutcome::Idle);
    assert!(state.last_ack.is_none());
    let snapshot = state.snapshot.unwrap();
    assert_eq!(snapshot.title, "Saved title");
    assert_eq!(snapshot.text, "Saved body 🦀");
    assert_eq!(snapshot.head, saved.head);
    assert_eq!(snapshot.replica_id, saved.replica_id);
    assert_eq!(
        snapshot
            .version
            .iter()
            .map(|v| (v.peer_id, v.counter))
            .collect::<Vec<_>>(),
        saved
            .version
            .iter()
            .map(|v| (v.peer_id, v.counter))
            .collect::<Vec<_>>()
    );
    restored
        .edit(
            "after-restart".into(),
            "New title".into(),
            "New body".into(),
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .doc_query(key("trove", "persisted-space"))
            .await
            .unwrap()
            .text,
        "New body"
    );
    restored.close().await.unwrap();
    drop(restored);
    client.close().await;
    drop(client);
    owner.close().await.unwrap();
    drop(owner);
    directory.close().unwrap();
}

#[tokio::test]
async fn stale_expected_version_conflicts_after_observing_another_edit() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let first = DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
        .await
        .unwrap();
    ready(&first).await;
    first
        .edit("seed".into(), "Seed".into(), "Initial".into())
        .await
        .unwrap();
    let draft_version = client
        .doc_query(key("trove", "shared-space"))
        .await
        .unwrap()
        .version;
    let second = DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
        .await
        .unwrap();
    ready(&second).await;
    second
        .edit("winner".into(), "Winner".into(), "Latest".into())
        .await
        .unwrap();
    until(&first, |state| {
        state.snapshot.as_ref().is_some_and(|s| s.text == "Latest")
    })
    .await;
    let error = first
        .edit_expected(
            "stale".into(),
            draft_version,
            "Stale title".into(),
            "Stale draft".into(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "Conflict");
    let state = until(&first, |s| s.outcome == DocumentUiOutcome::Conflict).await;
    assert_eq!(state.last_command_id, "stale");
    assert!(state.last_ack.is_none());
    assert_eq!(state.snapshot.unwrap().text, "Latest");
    assert_eq!(
        client
            .doc_query(key("trove", "shared-space"))
            .await
            .unwrap()
            .text,
        "Latest"
    );
    first.close().await.unwrap();
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn closing_one_session_leaves_same_client_sibling_editable() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let first = DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
        .await
        .unwrap();
    let second = DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
        .await
        .unwrap();
    ready(&first).await;
    ready(&second).await;
    first.close().await.unwrap();
    first.close().await.unwrap();
    assert_eq!(
        until(&first, |s| s.phase == UiPhase::Closed).await.phase,
        UiPhase::Closed
    );
    assert_eq!(
        first
            .edit("closed".into(), "Closed".into(), "Rejected".into())
            .await
            .unwrap_err()
            .code,
        "Closed"
    );
    assert!(!client.lifetime().is_cancelled());
    second
        .edit("live".into(), "Live".into(), "Still editable".into())
        .await
        .unwrap();
    assert_eq!(
        client
            .doc_query(key("trove", "shared-space"))
            .await
            .unwrap()
            .text,
        "Still editable"
    );
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn owned_native_stream_does_not_keep_dropped_session_alive() {
    fn assert_send_static<T: Stream<Item = DocumentUiState> + Send + 'static>(_: &T) {}

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let session =
        DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
            .await
            .unwrap();
    ready(&session).await;
    let states = session.states();
    assert_send_static(&states);
    drop(session);
    futures::pin_mut!(states);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = states
                .next()
                .await
                .expect("stream must publish its closed state");
            if state.phase == UiPhase::Closed {
                break;
            }
        }
        assert!(states.next().await.is_none());
    })
    .await
    .expect("dropping the session must cancel its watch");
    assert!(!client.lifetime().is_cancelled());
    let sibling =
        DocumentSession::create(client.clone(), "shared-space".into(), "shared.md".into())
            .await
            .unwrap();
    ready(&sibling).await;
    sibling
        .edit("after-drop".into(), "Live".into(), "Still editable".into())
        .await
        .unwrap();
    assert_eq!(
        client
            .doc_query(key("trove", "shared-space"))
            .await
            .unwrap()
            .text,
        "Still editable"
    );
    sibling.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}
