use super::*;
use crate::account_private::{CredentialUnavailable, key};
use weft_storage::Store;

const A: &[u8] = br#"{"credentials":{"token":"fixture-secret-a"}}"#;
const B: &[u8] = br#"{"credentials":{"token":"fixture-secret-b"}}"#;
fn id() -> String {
    ::uuid::Uuid::now_v7().to_string()
}
fn mutation(account: Account, expected_revision: u64) -> Mutation {
    Mutation {
        command_id: id(),
        expected_revision,
        record: Some(Record {
            value: Some(record::Value::Account(account.into())),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}
async fn snapshot(store: &ManagementStore, account: &str) -> Result<CredentialSnapshot> {
    let tx = store.begin().await?;
    let result = async {
        ManagementStore::lock(&tx).await?;
        store.credential_snapshot_in(&tx, account, "fixture").await
    }
    .await;
    finish(tx, result).await
}
fn state(value: &CredentialStatus, phase: CredentialPhase, revision: u64) {
    assert_eq!(value.phase, phase);
    assert_eq!(value.present, phase == CredentialPhase::Ready);
    assert_eq!(value.revision, revision);
}
fn conflict<T>(result: Result<T>) {
    assert_eq!(result.err().unwrap().code(), connectrpc::ErrorCode::Aborted);
}

async fn credential_contract(url: &str) {
    let platform = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let second_platform = Store::open(url).await.unwrap();
    let second = ManagementStore::open(&second_platform).await.unwrap();
    let mut account = Account {
        id: id(),
        provider: "fixture".into(),
        remote_id: id(),
        label: "fixture".into(),
        enabled: true,
        ..Default::default()
    };
    store.mutate(mutation(account.clone(), 0)).await.unwrap();
    state(
        &store.credential_state(&account.id).await.unwrap(),
        CredentialPhase::Missing,
        0,
    );
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::CredentialUnavailable(CredentialUnavailable::Missing))
    ));
    state(
        &store
            .delete_credential(&account.id, 0, &id())
            .await
            .unwrap(),
        CredentialPhase::Deleted,
        1,
    );
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::CredentialUnavailable(CredentialUnavailable::Deleted))
    ));
    conflict(
        store
            .put_credential(&account.id, 0, A.to_vec(), &id())
            .await,
    );
    assert!(matches!(
        store
            .put_credential(&account.id, 1, A.to_vec(), &id())
            .await,
        Err(Error::Private(PrivateError::InvalidPhase))
    ));
    state(
        &store
            .restore_credential(&account.id, 1, A.to_vec(), &id())
            .await
            .unwrap(),
        CredentialPhase::Ready,
        2,
    );
    let original = snapshot(&store, &account.id).await.unwrap();
    assert_eq!(
        (original.account_revision, original.credential_revision),
        (1, 2)
    );
    assert_eq!(original.payload, A);
    // Same canonical JSON is not a new content revision; command replay remains durable.
    let command = id();
    state(
        &store
            .put_credential(&account.id, 2, A.to_vec(), &command)
            .await
            .unwrap(),
        CredentialPhase::Ready,
        2,
    );
    state(
        &store
            .put_credential(&account.id, 2, B.to_vec(), &id())
            .await
            .unwrap(),
        CredentialPhase::Ready,
        3,
    );
    state(
        &store
            .put_credential(&account.id, 2, A.to_vec(), &command)
            .await
            .unwrap(),
        CredentialPhase::Ready,
        2,
    );
    assert!(matches!(
        store
            .put_credential(&account.id, 2, B.to_vec(), &command)
            .await,
        Err(Error::Private(PrivateError::CommandMismatch))
    ));
    state(
        &store
            .put_credential(&account.id, 3, A.to_vec(), &id())
            .await
            .unwrap(),
        CredentialPhase::Ready,
        4,
    );
    let returned = snapshot(&store, &account.id).await.unwrap();
    assert_eq!(returned.payload, original.payload);
    assert_eq!(returned.credential_revision, 4);
    conflict(
        store
            .put_credential(&account.id, 2, B.to_vec(), &id())
            .await,
    );
    conflict(store.delete_credential(&account.id, 2, &id()).await);
    state(
        &store
            .delete_credential(&account.id, 4, &id())
            .await
            .unwrap(),
        CredentialPhase::Deleted,
        5,
    );
    state(
        &store
            .delete_credential(&account.id, 5, &id())
            .await
            .unwrap(),
        CredentialPhase::Deleted,
        5,
    );
    state(
        &store
            .restore_credential(&account.id, 5, A.to_vec(), &id())
            .await
            .unwrap(),
        CredentialPhase::Ready,
        6,
    );
    // Independent pools serialize the whole CAS, including a put/delete race.
    let one = id();
    let two = id();
    let (a, b) = tokio::join!(
        store.put_credential(&account.id, 6, B.to_vec(), &one),
        second.delete_credential(&account.id, 6, &two)
    );
    match (a, b) {
        (Ok(v), Err(e)) | (Err(e), Ok(v)) => {
            assert_eq!(v.revision, 7);
            assert_eq!(e.code(), connectrpc::ErrorCode::Aborted);
        }
        _ => panic!("one CAS winner required"),
    }
    let current = store.credential_state(&account.id).await.unwrap();
    let ready = if current.present {
        store
            .put_credential(&account.id, 7, A.to_vec(), &id())
            .await
    } else {
        store
            .restore_credential(&account.id, 7, A.to_vec(), &id())
            .await
    }
    .unwrap();
    state(&ready, CredentialPhase::Ready, 8);
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let captured = store
        .credential_snapshot_in(&tx, &account.id, "fixture")
        .await
        .unwrap();
    assert_eq!(
        (captured.account_revision, captured.credential_revision),
        (1, 8)
    );
    let writer = second.clone();
    let account_id = account.id.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut pending = tokio::spawn(async move {
        started.send(()).unwrap();
        writer
            .put_credential(&account_id, 8, B.to_vec(), &id())
            .await
    });
    ready.await.unwrap();
    tokio::select! { result=&mut pending=>panic!("write escaped metadata lock: {result:?}"), _=tokio::time::sleep(std::time::Duration::from_millis(30))=>{} }
    let held = store
        .credential_snapshot_in(&tx, &account.id, "fixture")
        .await
        .unwrap();
    assert_eq!(held.payload, captured.payload);
    assert_eq!(held.credential_revision, 8);
    tx.commit().await.unwrap();
    state(&pending.await.unwrap().unwrap(), CredentialPhase::Ready, 9);
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    conflict(
        store
            .credential_snapshot_in(&tx, &account.id, "other-provider")
            .await,
    );
    tx.rollback().await.unwrap();
    account.enabled = false;
    store.mutate(mutation(account.clone(), 1)).await.unwrap();
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::Disabled)
    ));
    account.enabled = true;
    store.mutate(mutation(account.clone(), 2)).await.unwrap();
    assert_eq!(
        snapshot(&store, &account.id)
            .await
            .unwrap()
            .account_revision,
        3
    );
    let listed = store
        .list(Page {
            kind: "account".into(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    let changes = store
        .changes(ChangesRequest {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    let visible = serde_json::to_string(&(
        listed,
        changes,
        store.credential_state(&account.id).await.unwrap(),
    ))
    .unwrap();
    assert!(!visible.contains("fixture-secret"));
    // The old payload table is absent. Offline checking uses Weft's schema only.
    schema::validate_connection(&store.connection)
        .await
        .unwrap();
    schema::check_offline(&store.connection).await.unwrap();
    weft_account_private::validate_schema(&store.connection)
        .await
        .unwrap();
    drop(second);
    second_platform.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_credential_cas_aba_tombstone_snapshot_and_offline_contract() {
    let root = tempfile::tempdir().unwrap();
    credential_contract(&format!(
        "sqlite:{}",
        root.path().join("credential.db").display()
    ))
    .await;
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_credential_cas_aba_tombstone_snapshot_and_offline_contract() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    credential_contract(&url).await;
}

#[tokio::test]
async fn bootstrap_conflict_delete_and_restore_are_execution_gates() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = Account {
        id: id(),
        provider: "fixture".into(),
        remote_id: id(),
        label: "local label".into(),
        enabled: true,
        ..Default::default()
    };
    let tx = store.begin().await.unwrap();
    let result = store
        .mutate_in(
            &tx,
            mutation(account.clone(), 0),
            ScopeInitialization::Bootstrap,
        )
        .await;
    finish(tx, result).await.unwrap();
    state(
        &store.credential_state(&account.id).await.unwrap(),
        CredentialPhase::Bootstrapping,
        0,
    );
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::CredentialUnavailable(
            CredentialUnavailable::Bootstrapping
        ))
    ));
    assert!(matches!(
        store
            .put_credential(&account.id, 0, A.to_vec(), &id())
            .await,
        Err(Error::Private(PrivateError::Bootstrapping))
    ));
    // Re-saving local metadata cannot turn Bootstrap into an original replica.
    store.mutate(mutation(account.clone(), 1)).await.unwrap();
    state(
        &store.credential_state(&account.id).await.unwrap(),
        CredentialPhase::Bootstrapping,
        0,
    );
    let ready = Account {
        id: id(),
        remote_id: id(),
        ..account.clone()
    };
    store.mutate(mutation(ready.clone(), 0)).await.unwrap();
    store
        .put_credential(&ready.id, 0, A.to_vec(), &id())
        .await
        .unwrap();
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let local = private_read_in(&tx, &key(&ready.id)).await.unwrap();
    let dot = Dot {
        writer: if local.state.clock[0].writer == 1 {
            2
        } else {
            1
        },
        counter: 1,
    };
    let remote = PrivateState {
        key: key(&ready.id),
        binding: crate::account_private::identity(&ready),
        clock: vec![dot],
        delete_clock: vec![],
        candidates: vec![Candidate {
            dot,
            delete_clock_seen: vec![],
            payload: B.to_vec(),
        }],
    };
    let merged = private_merge_in(&tx, &remote).await.unwrap();
    assert_eq!(merged.phase, PrivatePhase::Conflict);
    tx.commit().await.unwrap();
    assert!(matches!(
        snapshot(&store, &ready.id).await,
        Err(Error::CredentialUnavailable(
            CredentialUnavailable::Conflict
        ))
    ));
    assert!(matches!(
        store.prepare_browser_credential(&ready.id).await,
        Err(Error::CredentialUnavailable(
            CredentialUnavailable::Conflict
        ))
    ));
    assert!(matches!(
        store
            .put_credential(&ready.id, merged.revision, A.to_vec(), &id())
            .await,
        Err(Error::Private(PrivateError::InvalidPhase))
    ));
    let resolved = store
        .resolve_credential(&ready.id, merged.revision, B.to_vec(), &id())
        .await
        .unwrap();
    state(&resolved, CredentialPhase::Ready, merged.revision + 1);
    assert_eq!(snapshot(&store, &ready.id).await.unwrap().payload, B);
    let deleted = store
        .delete_credential(&ready.id, resolved.revision, &id())
        .await
        .unwrap();
    assert!(matches!(
        store.prepare_browser_credential(&ready.id).await,
        Err(Error::CredentialUnavailable(CredentialUnavailable::Deleted))
    ));
    let restored = store
        .restore_credential(&ready.id, deleted.revision, A.to_vec(), &id())
        .await
        .unwrap();
    state(&restored, CredentialPhase::Ready, deleted.revision + 1);
    drop(store);
    platform.close().await.unwrap();
}
