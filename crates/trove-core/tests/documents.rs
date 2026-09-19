#![cfg(not(target_arch = "wasm32"))]

use futures::{Stream, StreamExt};
use std::time::Duration;
use trove_core::{
    ItemBodyAvailability, ItemBodyKey, ItemDocumentSession, ItemDocumentUiOutcome,
    ItemDocumentUiState, ItemSnapshot, ItemSpaceKey, UiPhase, create_document,
};
use weft_core::{
    client::Client,
    items::{
        ApplyItems, EditItemBody, GetItem, ImportItemBody, ImportItems, ItemBodyImport, ItemImport,
        ItemKind, ItemMutation, ItemRef, PageItemBody, PageItems,
    },
    service::Owner,
};

fn space(workspace: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace.into(),
    }
}

async fn until(
    session: &ItemDocumentSession,
    predicate: impl Fn(&ItemDocumentUiState) -> bool,
) -> ItemDocumentUiState {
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

async fn ready(session: &ItemDocumentSession) -> ItemDocumentUiState {
    until(session, |state| {
        state.phase == UiPhase::Ready
            && state.metadata.is_some()
            && state
                .body
                .as_ref()
                .is_some_and(|body| body.state.availability == ItemBodyAvailability::Ready)
    })
    .await
}

async fn metadata(client: &Client, key: &ItemBodyKey) -> ItemSnapshot {
    client
        .item_snapshot(GetItem {
            space: key.space.clone(),
            item_id: key.item_id.clone(),
        })
        .await
        .unwrap()
}

async fn sync_organization(source: &Client, target: &Client, space: &ItemSpaceKey) {
    let mut after = 0;
    loop {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        if page.entries.is_empty() {
            assert_eq!(after, page.state.head);
            break;
        }
        assert!(page.through > after);
        let count = page.entries.len();
        let imported = target
            .item_import(ImportItems {
                space: space.clone(),
                entries: page
                    .entries
                    .into_iter()
                    .map(|batch| ItemImport {
                        batch_id: batch.batch_id,
                        bytes: batch.bytes,
                    })
                    .collect(),
            })
            .await
            .unwrap();
        assert_eq!(imported.receipts.len(), count);
        assert!(imported.receipts.iter().all(|receipt| receipt.durable));
        after = page.through;
        if after == page.state.head {
            break;
        }
    }
}

async fn sync_body(source: &Client, target: &Client, key: &ItemBodyKey) {
    let mut after = 0;
    loop {
        let page = source
            .item_body_page(PageItemBody {
                key: key.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        if page.entries.is_empty() {
            assert_eq!(after, page.state.head);
            break;
        }
        assert!(page.through > after);
        let count = page.entries.len();
        let imported = target
            .item_body_import_many(ImportItemBody {
                key: key.clone(),
                entries: page
                    .entries
                    .into_iter()
                    .map(|batch| ItemBodyImport {
                        key: batch.key,
                        schema_version: batch.schema_version,
                        batch_id: batch.batch_id,
                        bytes: batch.bytes,
                    })
                    .collect(),
            })
            .await
            .unwrap();
        assert_eq!(imported.receipts.len(), count);
        assert!(imported.receipts.iter().all(|receipt| receipt.durable));
        after = page.through;
        if after == page.state.head {
            break;
        }
    }
}

#[tokio::test]
async fn creation_is_explicit_idempotent_and_keeps_same_titles_distinct() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    assert_eq!(created.key.space, space("shared-space"));
    assert!(!created.key.item_id.is_empty());
    assert_ne!(created.key.item_id, "shared.md");
    assert!(created.receipt.durable && created.receipt.applied);
    assert!(!created.receipt.duplicate);
    let item = metadata(&client, &created.key).await;
    assert_eq!(item.item.summary.id, created.key.item_id);
    assert_eq!(item.item.summary.kind, ItemKind::Document);
    assert_eq!(item.item.summary.title, "shared.md");
    assert_eq!(item.item.body_ref.as_ref(), Some(&created.key.item_id));
    assert_eq!(item.state.item_count, 1);
    let initial = client.item_body_get(created.key.clone()).await.unwrap();
    assert_eq!(initial.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(initial.text.as_deref(), Some(""));
    assert!(initial.state.peer_id.is_some());
    assert!(!initial.state.selected);

    let retry = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    assert_eq!(retry.key, created.key);
    assert!(retry.receipt.durable && retry.receipt.applied && retry.receipt.duplicate);
    assert_eq!(retry.receipt.batch_id, created.receipt.batch_id);
    assert_eq!(retry.receipt.sequence, created.receipt.sequence);
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        initial
    );
    assert_eq!(
        client
            .item_state(space("shared-space"))
            .await
            .unwrap()
            .item_count,
        1
    );

    let another = create_document(
        client.clone(),
        "shared-space".into(),
        "create-another".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    assert_ne!(another.key, created.key);
    assert_eq!(
        client
            .item_state(space("shared-space"))
            .await
            .unwrap()
            .item_count,
        2
    );
    assert!(
        ItemDocumentSession::open_selected(
            client.clone(),
            "shared-space".into(),
            "shared.md".into()
        )
        .await
        .is_err()
    );
    assert_eq!(
        client
            .item_state(space("shared-space"))
            .await
            .unwrap()
            .item_count,
        2
    );
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn observation_open_keeps_body_unselected_and_allows_edits() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "observe-space".into(),
        "create".into(),
        "Observed document".into(),
    )
    .await
    .unwrap();
    let initial = client.item_body_get(created.key.clone()).await.unwrap();
    assert!(!initial.state.selected);
    let session = ItemDocumentSession::open(
        client.clone(),
        "observe-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let observed = ready(&session).await;
    assert_eq!(observed.body.as_ref(), Some(&initial));
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        initial
    );

    session
        .save_title("title".into(), "Edited without selection".into())
        .await
        .unwrap();
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        initial
    );
    let saved = session
        .save_body("body".into(), "Body edit selects its own local data".into())
        .await
        .unwrap();
    assert!(saved.receipt.durable && saved.receipt.applied);
    assert!(saved.snapshot.state.selected);
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "Edited without selection"
    );
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        saved.snapshot
    );
    session.close().await.unwrap();
    assert!(!client.lifetime().is_cancelled());
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn fixed_app_isolates_same_title_and_command_ids() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let other_space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: "shared-space".into(),
    };
    let foreign_key = ItemBodyKey {
        space: other_space.clone(),
        item_id: created.key.item_id.clone(),
    };
    assert!(
        client
            .item_get(GetItem {
                space: foreign_key.space.clone(),
                item_id: foreign_key.item_id.clone(),
            })
            .await
            .is_err()
    );
    let missing = client.item_body_get(foreign_key).await.unwrap();
    assert_eq!(missing.state.availability, ItemBodyAvailability::NotLoaded);
    assert_eq!(missing.text, None);
    assert_eq!(missing.state.peer_id, None);

    let other = client
        .item_apply(ApplyItems {
            space: other_space.clone(),
            command_id: "create".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "document".into(),
                kind: ItemKind::Document,
                title: "shared.md".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    let other_key = ItemBodyKey {
        space: other_space,
        item_id: other.created_items["document"].clone(),
    };
    client
        .item_apply(ApplyItems {
            space: other_key.space.clone(),
            command_id: "same-command".into(),
            expected_version: Some(other.state.applied_version),
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(other_key.item_id.clone()),
                title: "Other product".into(),
            }],
        })
        .await
        .unwrap();
    let other_version = client
        .item_body_get(other_key.clone())
        .await
        .unwrap()
        .state
        .applied_version;
    client
        .item_body_edit(EditItemBody {
            key: other_key.clone(),
            command_id: "same-command".into(),
            expected_version: Some(other_version),
            text: "Other content".into(),
        })
        .await
        .unwrap();
    let session = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let initial = ready(&session).await;
    assert_eq!(initial.key, created.key);
    let title = session
        .save_title("same-command".into(), "Trove".into())
        .await
        .unwrap();
    let state = until(&session, |state| {
        state.title_save.outcome == ItemDocumentUiOutcome::Acknowledged
    })
    .await;
    assert_eq!(state.title_save.last_ack.as_ref(), Some(&title.receipt));
    assert_eq!(state.body_save.outcome, ItemDocumentUiOutcome::Idle);
    assert!(state.body_save.last_ack.is_none());
    let body = session
        .save_body("same-command".into(), "Product content".into())
        .await
        .unwrap();
    let state = until(&session, |state| {
        state.body_save.outcome == ItemDocumentUiOutcome::Acknowledged
    })
    .await;
    assert_eq!(state.title_save.last_ack.as_ref(), Some(&title.receipt));
    assert_eq!(state.body_save.last_ack.as_ref(), Some(&body.receipt));
    assert!(body.receipt.durable && body.receipt.applied && !body.receipt.duplicate);
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "Trove"
    );
    assert_eq!(
        client
            .item_body_get(created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Product content")
    );
    assert_eq!(
        metadata(&client, &other_key).await.item.summary.title,
        "Other product"
    );
    assert_eq!(
        client
            .item_body_get(other_key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Other content")
    );
    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn workspaces_isolate_same_title_and_command_ids() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let first_created = create_document(
        client.clone(),
        "first-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    assert!(
        ItemDocumentSession::open_selected(
            client.clone(),
            "second-space".into(),
            first_created.key.item_id.clone(),
        )
        .await
        .is_err()
    );
    assert_eq!(
        client
            .item_state(space("second-space"))
            .await
            .unwrap()
            .item_count,
        0
    );
    let second_created = create_document(
        client.clone(),
        "second-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let first = ItemDocumentSession::open_selected(
        client.clone(),
        "first-space".into(),
        first_created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let second = ItemDocumentSession::open_selected(
        client.clone(),
        "second-space".into(),
        second_created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&first).await;
    ready(&second).await;
    first
        .save_title("same-command".into(), "First".into())
        .await
        .unwrap();
    first
        .save_body("same-command".into(), "One".into())
        .await
        .unwrap();
    second
        .save_title("same-command".into(), "Second".into())
        .await
        .unwrap();
    second
        .save_body("same-command".into(), "Two".into())
        .await
        .unwrap();
    assert_eq!(
        metadata(&client, &first_created.key)
            .await
            .item
            .summary
            .title,
        "First"
    );
    assert_eq!(
        metadata(&client, &second_created.key)
            .await
            .item
            .summary
            .title,
        "Second"
    );
    assert_eq!(
        client
            .item_body_get(first_created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("One")
    );
    assert_eq!(
        client
            .item_body_get(second_created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Two")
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
    let created = create_document(
        client.clone(),
        "persisted-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let session = ItemDocumentSession::open_selected(
        client.clone(),
        "persisted-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&session).await;
    session
        .save_title("persist-title".into(), "Saved title".into())
        .await
        .unwrap();
    session
        .save_body("persist-body".into(), "Saved body 🦀".into())
        .await
        .unwrap();
    let saved_metadata = metadata(&client, &created.key).await;
    let saved_body = client.item_body_get(created.key.clone()).await.unwrap();
    session.close().await.unwrap();
    assert!(
        client
            .item_body_get(created.key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    drop(session);
    client.close().await;
    drop(client);
    owner.close().await.unwrap();
    drop(owner);

    let owner = Owner::open(&database).await.unwrap();
    let client = Client::direct(owner.clone());
    let restored = ItemDocumentSession::open_selected(
        client.clone(),
        "persisted-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let state = ready(&restored).await;
    assert_eq!(state.key, created.key);
    assert_eq!(state.title_save.outcome, ItemDocumentUiOutcome::Idle);
    assert_eq!(state.body_save.outcome, ItemDocumentUiOutcome::Idle);
    assert!(state.title_save.last_ack.is_none());
    assert!(state.body_save.last_ack.is_none());
    let restored_metadata = state.metadata.unwrap();
    assert_eq!(restored_metadata.item, saved_metadata.item);
    assert_eq!(restored_metadata.state, saved_metadata.state);
    assert_eq!(restored_metadata.item.summary.title, "Saved title");
    let restored_body = state.body.unwrap();
    assert_eq!(restored_body, saved_body);
    assert_eq!(restored_body.text.as_deref(), Some("Saved body 🦀"));
    restored
        .save_title("after-restart-title".into(), "New title".into())
        .await
        .unwrap();
    restored
        .save_body("after-restart-body".into(), "New body".into())
        .await
        .unwrap();
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "New title"
    );
    assert_eq!(
        client
            .item_body_get(created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("New body")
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
async fn title_and_body_versions_and_duplicate_receipts_are_independent() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let session = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let initial = ready(&session).await;
    let title_version = initial.metadata.unwrap().state.applied_version;
    let body_before = initial.body.unwrap();
    let title = session
        .save_title_expected(
            "same-command".into(),
            title_version.clone(),
            "Renamed".into(),
        )
        .await
        .unwrap();
    assert_ne!(title.state.applied_version, title_version);
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        body_before
    );
    let body = session
        .save_body_expected(
            "same-command".into(),
            body_before.state.applied_version.clone(),
            "Independent body 🦀".into(),
        )
        .await
        .unwrap();
    assert_ne!(
        body.snapshot.state.applied_version,
        body_before.state.applied_version
    );
    assert_eq!(metadata(&client, &created.key).await.state, title.state);
    assert_eq!(body.snapshot.text.as_deref(), Some("Independent body 🦀"));
    assert!(!title.receipt.duplicate && !body.receipt.duplicate);

    let title_retry = session
        .save_title("same-command".into(), "Renamed".into())
        .await
        .unwrap();
    let body_retry = session
        .save_body("same-command".into(), "Independent body 🦀".into())
        .await
        .unwrap();
    assert!(title_retry.receipt.duplicate && body_retry.receipt.duplicate);
    assert_eq!(title_retry.receipt.batch_id, title.receipt.batch_id);
    assert_eq!(title_retry.receipt.sequence, title.receipt.sequence);
    assert_eq!(body_retry.receipt.batch_id, body.receipt.batch_id);
    assert_eq!(body_retry.receipt.sequence, body.receipt.sequence);
    assert_eq!(
        body_retry.snapshot.state.applied_version,
        body.snapshot.state.applied_version
    );
    assert_eq!(
        metadata(&client, &created.key).await.state.applied_version,
        title.state.applied_version
    );

    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn stale_expected_versions_conflict_after_observing_another_edit() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let first = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&first).await;
    first
        .save_title("seed-title".into(), "Seed".into())
        .await
        .unwrap();
    first
        .save_body("seed-body".into(), "Initial".into())
        .await
        .unwrap();
    let title_draft = metadata(&client, &created.key).await.state.applied_version;
    let body_draft = client
        .item_body_get(created.key.clone())
        .await
        .unwrap()
        .state
        .applied_version;
    let second = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&second).await;
    second
        .save_title("winner-title".into(), "Winner".into())
        .await
        .unwrap();
    second
        .save_body("winner-body".into(), "Latest".into())
        .await
        .unwrap();
    until(&first, |state| {
        state
            .metadata
            .as_ref()
            .is_some_and(|value| value.item.summary.title == "Winner")
            && state
                .body
                .as_ref()
                .is_some_and(|value| value.text.as_deref() == Some("Latest"))
    })
    .await;
    assert_eq!(
        first
            .save_title_expected("stale-title".into(), title_draft, "Stale title".into())
            .await
            .unwrap_err()
            .code,
        "Conflict"
    );
    assert_eq!(
        first
            .save_body_expected("stale-body".into(), body_draft, "Stale draft".into())
            .await
            .unwrap_err()
            .code,
        "Conflict"
    );
    let state = until(&first, |state| {
        state.title_save.outcome == ItemDocumentUiOutcome::Conflict
            && state.body_save.outcome == ItemDocumentUiOutcome::Conflict
    })
    .await;
    assert_eq!(state.title_save.last_command_id, "stale-title");
    assert_eq!(state.body_save.last_command_id, "stale-body");
    assert!(state.title_save.last_ack.is_none());
    assert!(state.body_save.last_ack.is_none());
    assert_eq!(state.metadata.unwrap().item.summary.title, "Winner");
    assert_eq!(state.body.unwrap().text.as_deref(), Some("Latest"));
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "Winner"
    );
    assert_eq!(
        client
            .item_body_get(created.key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Latest")
    );

    first
        .save_body("fresh-body".into(), "Fresh body".into())
        .await
        .unwrap();
    let state = until(&first, |state| {
        state.body_save.outcome == ItemDocumentUiOutcome::Acknowledged
    })
    .await;
    assert_eq!(state.title_save.outcome, ItemDocumentUiOutcome::Conflict);
    assert_eq!(state.title_save.last_command_id, "stale-title");
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "Winner"
    );
    first.close().await.unwrap();
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn replicas_share_one_creation_and_wait_for_body_initialization() {
    let left_owner = Owner::open("sqlite::memory:").await.unwrap();
    let right_owner = Owner::open("sqlite::memory:").await.unwrap();
    let left = Client::direct(left_owner.clone());
    let right = Client::direct(right_owner.clone());
    let created = create_document(
        left.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    // Replicate this creation; a second same-title Create would have a different identity.
    sync_organization(&left, &right, &created.key.space).await;
    assert_eq!(
        metadata(&right, &created.key).await.item.body_ref.as_ref(),
        Some(&created.key.item_id)
    );
    let missing = right.item_body_get(created.key.clone()).await.unwrap();
    assert_eq!(missing.state.availability, ItemBodyAvailability::NotLoaded);
    assert_eq!(missing.text, None);
    assert_eq!(missing.state.head, 0);
    assert!(!missing.state.selected);
    let right_session = ItemDocumentSession::open_selected(
        right.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let waiting = until(&right_session, |state| {
        state.metadata.is_some()
            && state.body.as_ref().is_some_and(|body| {
                body.state.availability == ItemBodyAvailability::AwaitingInitialization
            })
    })
    .await;
    let waiting_body = waiting.body.unwrap();
    assert_eq!(waiting_body.text, None);
    assert!(waiting_body.state.selected);
    assert!(
        right_session
            .save_body("too-early".into(), "Must not initialize".into())
            .await
            .is_err()
    );
    assert_eq!(
        right.item_body_get(created.key.clone()).await.unwrap(),
        waiting_body
    );
    sync_body(&left, &right, &created.key).await;
    assert_eq!(
        ready(&right_session).await.body.unwrap().text.as_deref(),
        Some("")
    );
    let left_session = ItemDocumentSession::open_selected(
        left.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&left_session).await;
    let left_edit = left_session
        .save_body("left-edit".into(), "Left 🦀".into())
        .await
        .unwrap();
    let right_edit = right_session
        .save_body("right-edit".into(), "Right 🌱".into())
        .await
        .unwrap();
    assert_ne!(
        left_edit.snapshot.state.peer_id,
        right_edit.snapshot.state.peer_id
    );
    sync_body(&left, &right, &created.key).await;
    sync_body(&right, &left, &created.key).await;
    let left_body = left.item_body_get(created.key.clone()).await.unwrap();
    let right_body = right.item_body_get(created.key.clone()).await.unwrap();
    assert_eq!(left_body.text, right_body.text);
    assert_eq!(
        left_body.state.applied_version,
        right_body.state.applied_version
    );
    let text = left_body.text.as_deref().unwrap();
    assert!(
        text.contains("Left 🦀") && text.contains("Right 🌱"),
        "{text}"
    );
    assert_eq!(left_body.state.pending, 0);
    assert_eq!(right_body.state.pending, 0);
    assert_eq!(metadata(&left, &created.key).await.state.item_count, 1);
    assert_eq!(metadata(&right, &created.key).await.state.item_count, 1);
    left_session.close().await.unwrap();
    right_session.close().await.unwrap();
    left.close().await;
    right.close().await;
    left_owner.close().await.unwrap();
    right_owner.close().await.unwrap();
}

#[tokio::test]
async fn deletion_rejects_new_saves_and_restore_preserves_body_and_receipt() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let session = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let initial = ready(&session).await;
    let original_version = initial.body.unwrap().state.applied_version;
    let saved = session
        .save_body_expected(
            "save-body".into(),
            original_version.clone(),
            "Retained".into(),
        )
        .await
        .unwrap();
    client
        .item_apply(ApplyItems {
            space: created.key.space.clone(),
            command_id: "delete".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Delete {
                item: ItemRef::Id(created.key.item_id.clone()),
            }],
        })
        .await
        .unwrap();
    until(&session, |state| {
        state
            .metadata
            .as_ref()
            .is_some_and(|value| !value.item.summary.alive)
    })
    .await;
    assert!(
        session
            .save_title("deleted-title".into(), "Rejected".into())
            .await
            .is_err()
    );
    assert!(
        session
            .save_body("deleted-body".into(), "Rejected".into())
            .await
            .is_err()
    );
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        saved.snapshot
    );
    let duplicate = client
        .item_body_edit(EditItemBody {
            key: created.key.clone(),
            command_id: "save-body".into(),
            expected_version: Some(original_version),
            text: "Retained".into(),
        })
        .await
        .unwrap();
    assert!(duplicate.receipt.durable && duplicate.receipt.applied && duplicate.receipt.duplicate);
    assert_eq!(duplicate.receipt.batch_id, saved.receipt.batch_id);
    assert_eq!(duplicate.receipt.sequence, saved.receipt.sequence);
    client
        .item_apply(ApplyItems {
            space: created.key.space.clone(),
            command_id: "restore".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Restore {
                item: ItemRef::Id(created.key.item_id.clone()),
            }],
        })
        .await
        .unwrap();
    let restored = until(&session, |state| {
        state
            .metadata
            .as_ref()
            .is_some_and(|value| value.item.summary.alive)
    })
    .await;
    assert_eq!(
        restored.metadata.unwrap().item.body_ref.as_ref(),
        Some(&created.key.item_id)
    );
    assert_eq!(
        client.item_body_get(created.key.clone()).await.unwrap(),
        saved.snapshot
    );
    session
        .save_body_expected(
            "after-restore".into(),
            saved.snapshot.state.applied_version,
            "Editable again".into(),
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .item_body_get(created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Editable again")
    );
    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn closing_one_session_leaves_same_client_sibling_editable() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let first = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    let second = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&first).await;
    ready(&second).await;
    first.close().await.unwrap();
    first.close().await.unwrap();
    assert_eq!(
        until(&first, |state| state.phase == UiPhase::Closed)
            .await
            .phase,
        UiPhase::Closed
    );
    assert_eq!(
        first
            .save_title("closed-title".into(), "Closed".into())
            .await
            .unwrap_err()
            .code,
        "Closed"
    );
    assert_eq!(
        first
            .save_body("closed-body".into(), "Rejected".into())
            .await
            .unwrap_err()
            .code,
        "Closed"
    );
    assert!(!client.lifetime().is_cancelled());
    assert!(
        client
            .item_body_get(created.key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    second
        .save_title("live-title".into(), "Live".into())
        .await
        .unwrap();
    second
        .save_body("live-body".into(), "Still editable".into())
        .await
        .unwrap();
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "Live"
    );
    assert_eq!(
        client
            .item_body_get(created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Still editable")
    );
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn owned_native_stream_does_not_keep_dropped_session_alive() {
    fn assert_send_static<T: Stream<Item = ItemDocumentUiState> + Send + 'static>(_: &T) {}

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let created = create_document(
        client.clone(),
        "shared-space".into(),
        "create".into(),
        "shared.md".into(),
    )
    .await
    .unwrap();
    let session = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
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
    let sibling = ItemDocumentSession::open_selected(
        client.clone(),
        "shared-space".into(),
        created.key.item_id.clone(),
    )
    .await
    .unwrap();
    ready(&sibling).await;
    sibling
        .save_title("after-drop-title".into(), "Live".into())
        .await
        .unwrap();
    sibling
        .save_body("after-drop-body".into(), "Still editable".into())
        .await
        .unwrap();
    assert_eq!(
        metadata(&client, &created.key).await.item.summary.title,
        "Live"
    );
    assert_eq!(
        client
            .item_body_get(created.key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("Still editable")
    );
    sibling.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}
