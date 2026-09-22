use super::*;
use weft_storage::Store;

const A: &[u8] = br#"{"credentials":{"token":"fixture-secret-a"}}"#;
const B: &[u8] = br#"{"credentials":{"token":"fixture-secret-b"}}"#;

fn id() -> String {
    ::uuid::Uuid::new_v4().to_string()
}

fn mutation(value: record::Value, expected_revision: u64) -> Mutation {
    Mutation {
        command_id: id(),
        expected_revision,
        record: Some(Record {
            value: Some(value),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

async fn snapshot(store: &ManagementStore, account_id: &str) -> Result<CredentialSnapshot> {
    let tx = store.begin().await?;
    let result = async {
        ManagementStore::lock(&tx).await?;
        store
            .credential_snapshot_in(&tx, account_id, "fixture")
            .await
    }
    .await;
    finish(tx, result).await
}

fn state(value: &CredentialStatus, present: bool, revision: u64) {
    assert_eq!(value.present, present);
    assert_eq!(value.revision, revision);
}

fn one_cas_winner(a: Result<CredentialStatus>, b: Result<CredentialStatus>, revision: u64) {
    match (a, b) {
        (Ok(winner), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(winner)) => {
            assert_eq!(winner.revision, revision);
        }
        other => panic!("expected one CAS winner and one conflict: {other:?}"),
    }
}

async fn credential_contract(url: &str) {
    let platform = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let second_platform = Store::open(url).await.unwrap();
    let second = ManagementStore::open(&second_platform).await.unwrap();
    assert_eq!(store.node_id, second.node_id);
    let mut account = Account {
        id: id(),
        provider: "fixture".into(),
        remote_id: id(),
        label: "fixture".into(),
        enabled: true,
        ..Default::default()
    };
    store
        .mutate(mutation(record::Value::Account(account.clone().into()), 0))
        .await
        .unwrap();
    state(
        &store.credential_state(&account.id).await.unwrap(),
        false,
        0,
    );
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::NotFound)
    ));

    // An explicit deletion of an absent credential still creates a revision.
    state(
        &store.delete_credential(&account.id, 0).await.unwrap(),
        false,
        1,
    );
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        store.put_credential(&account.id, 0, A.to_vec()).await,
        Err(Error::Conflict)
    ));
    state(
        &store
            .put_credential(&account.id, 1, A.to_vec())
            .await
            .unwrap(),
        true,
        2,
    );
    let original = snapshot(&store, &account.id).await.unwrap();
    assert_eq!(original.account_revision, 1);
    assert_eq!(original.credential_revision, 2);
    assert_eq!(original.payload, A);
    state(
        &store
            .put_credential(&account.id, 2, A.to_vec())
            .await
            .unwrap(),
        true,
        3,
    );
    state(
        &store
            .put_credential(&account.id, 3, B.to_vec())
            .await
            .unwrap(),
        true,
        4,
    );
    state(
        &store
            .put_credential(&account.id, 4, A.to_vec())
            .await
            .unwrap(),
        true,
        5,
    );
    let returned = snapshot(&store, &account.id).await.unwrap();
    assert_eq!(returned.payload, original.payload);
    assert_eq!(returned.credential_revision, 5);
    assert_ne!(returned.credential_revision, original.credential_revision);
    assert!(matches!(
        store.put_credential(&account.id, 2, B.to_vec()).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        store.delete_credential(&account.id, 2).await,
        Err(Error::Conflict)
    ));

    state(
        &store.delete_credential(&account.id, 5).await.unwrap(),
        false,
        6,
    );
    let tombstone = credential::Entity::find_by_id((store.node_id.clone(), account.id.clone()))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tombstone.revision, 6);
    assert!(tombstone.payload.is_none());
    state(
        &store.delete_credential(&account.id, 6).await.unwrap(),
        false,
        7,
    );
    assert!(matches!(
        store.put_credential(&account.id, 0, A.to_vec()).await,
        Err(Error::Conflict)
    ));
    state(
        &store
            .put_credential(&account.id, 7, A.to_vec())
            .await
            .unwrap(),
        true,
        8,
    );

    // Separate real pools race on the same metadata lock, including delete/put.
    let (a, b) = tokio::join!(
        store.put_credential(&account.id, 8, B.to_vec()),
        second.delete_credential(&account.id, 8),
    );
    one_cas_winner(a, b, 9);
    let (a, b) = tokio::join!(
        store.put_credential(&account.id, 9, A.to_vec()),
        second.put_credential(&account.id, 9, A.to_vec()),
    );
    one_cas_winner(a, b, 10);
    state(
        &store.credential_state(&account.id).await.unwrap(),
        true,
        10,
    );

    // A snapshot and its revisions remain under the caller's metadata lock.
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let captured = store
        .credential_snapshot_in(&tx, &account.id, "fixture")
        .await
        .unwrap();
    assert_eq!(
        (captured.account_revision, captured.credential_revision),
        (1, 10)
    );
    assert_eq!(captured.payload, A);
    let writer = second.clone();
    let account_id = account.id.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut pending = tokio::spawn(async move {
        started.send(()).unwrap();
        writer.put_credential(&account_id, 10, B.to_vec()).await
    });
    ready.await.unwrap();
    tokio::select! {
        result = &mut pending => panic!("credential write escaped metadata lock: {result:?}"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
    }
    let held = store
        .credential_snapshot_in(&tx, &account.id, "fixture")
        .await
        .unwrap();
    assert_eq!(held.credential_revision, captured.credential_revision);
    assert_eq!(held.payload, captured.payload);
    tx.commit().await.unwrap();
    state(&pending.await.unwrap().unwrap(), true, 11);

    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    assert!(matches!(
        store
            .credential_snapshot_in(&tx, &account.id, "other-provider")
            .await,
        Err(Error::Conflict)
    ));
    tx.rollback().await.unwrap();
    account.enabled = false;
    store
        .mutate(mutation(record::Value::Account(account.clone().into()), 1))
        .await
        .unwrap();
    assert!(matches!(
        snapshot(&store, &account.id).await,
        Err(Error::Disabled)
    ));
    account.enabled = true;
    store
        .mutate(mutation(record::Value::Account(account.clone().into()), 2))
        .await
        .unwrap();
    assert_eq!(
        snapshot(&store, &account.id)
            .await
            .unwrap()
            .account_revision,
        3
    );

    // A different real platform identity has its own (node, account) revision.
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let remote_node = remote.identity().await.unwrap();
    assert_ne!(remote_node, store.node_id);
    let remote_store = ManagementStore {
        connection: store.connection.clone(),
        node_id: remote_node,
    };
    state(
        &remote_store.credential_state(&account.id).await.unwrap(),
        false,
        0,
    );
    assert!(matches!(
        snapshot(&remote_store, &account.id).await,
        Err(Error::NotFound)
    ));
    state(
        &remote_store
            .put_credential(&account.id, 0, A.to_vec())
            .await
            .unwrap(),
        true,
        1,
    );
    state(
        &store.credential_state(&account.id).await.unwrap(),
        true,
        11,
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

    // Offline validation reads only identity/revision/reference columns. It
    // neither parses a secret nor needs valid provider JSON to check metadata.
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    credential::Entity::update_many()
        .col_expr(credential::Column::Payload, Expr::val(vec![0xff_u8, 0xfe]))
        .filter(credential::Column::NodeId.eq(&store.node_id))
        .filter(credential::Column::AccountId.eq(&account.id))
        .exec(&tx)
        .await
        .unwrap();
    state(
        &credential_state_in(&tx, &store.node_id, &account.id)
            .await
            .unwrap(),
        true,
        11,
    );
    schema::check_credentials(&tx).await.unwrap();
    // An empty node sorts before every valid key: the first page must inspect it.
    credential::Entity::update_many()
        .col_expr(credential::Column::NodeId, Expr::val(""))
        .filter(credential::Column::NodeId.eq(&remote_store.node_id))
        .filter(credential::Column::AccountId.eq(&account.id))
        .exec(&tx)
        .await
        .unwrap();
    assert!(matches!(
        schema::check_credentials(&tx).await,
        Err(Error::Schema)
    ));
    tx.rollback().await.unwrap();

    // DDL rejects stored revision zero; a real maximum revision never wraps.
    assert!(
        credential::Entity::update_many()
            .col_expr(credential::Column::Revision, Expr::val(0_i64))
            .filter(credential::Column::NodeId.eq(&store.node_id))
            .filter(credential::Column::AccountId.eq(&account.id))
            .exec(&store.connection)
            .await
            .is_err()
    );
    credential::Entity::update_many()
        .col_expr(credential::Column::Revision, Expr::val(i64::MAX))
        .filter(credential::Column::NodeId.eq(&store.node_id))
        .filter(credential::Column::AccountId.eq(&account.id))
        .exec(&store.connection)
        .await
        .unwrap();
    for expected in [0, i64::MAX as u64 - 1, u64::MAX] {
        assert!(matches!(
            store
                .put_credential(&account.id, expected, A.to_vec())
                .await,
            Err(Error::Conflict)
        ));
    }
    assert!(matches!(
        store
            .put_credential(&account.id, i64::MAX as u64, A.to_vec())
            .await,
        Err(Error::Capacity)
    ));
    assert!(matches!(
        store.delete_credential(&account.id, i64::MAX as u64).await,
        Err(Error::Capacity)
    ));
    state(
        &store.credential_state(&account.id).await.unwrap(),
        true,
        i64::MAX as u64,
    );
    assert_eq!(snapshot(&store, &account.id).await.unwrap().payload, B);
    schema::check_credentials(&store.connection).await.unwrap();

    drop(remote_store);
    remote.close().await.unwrap();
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

async fn source_contract(url: &str) {
    let platform = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let remote_node = remote.identity().await.unwrap();
    let source = Source {
        id: id(),
        workspace_id: "fixture".into(),
        provider: "fixture".into(),
        remote_id: id(),
        label: "fixture".into(),
        entry_name: "fixture.bin".into(),
        execution_node_id: platform.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    for invalid in [
        "".into(),
        " owner-x".into(),
        "owner/x".into(),
        "节点".into(),
        "x".repeat(129),
    ] {
        let mut bad = source.clone();
        bad.execution_node_id = invalid;
        assert!(matches!(
            store
                .mutate(mutation(record::Value::Source(bad.into()), 0))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    let create = mutation(record::Value::Source(source.clone().into()), 0);
    store.mutate(create.clone()).await.unwrap();
    let mut reassigned = source.clone();
    reassigned.execution_node_id = remote_node.clone();
    assert!(matches!(
        store
            .mutate(mutation(record::Value::Source(reassigned.into()), 1))
            .await,
        Err(Error::Conflict)
    ));
    let mut renamed = source.clone();
    renamed.label = "renamed".into();
    store
        .mutate(mutation(record::Value::Source(renamed.clone().into()), 1))
        .await
        .unwrap();
    assert!(store.mutate(create).await.unwrap().duplicate);
    let current = store
        .get(Key {
            kind: "source".into(),
            id: source.id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current.revision, 2);
    let Some(record::Value::Source(current)) = current.value else {
        panic!("source required")
    };
    assert_eq!(current.execution_node_id, store.node_id);

    // Foreign-node sources can be replicated, but file jobs execute only on
    // their frozen execution node.
    let mut foreign = renamed;
    foreign.id = id();
    foreign.remote_id = id();
    foreign.execution_node_id = remote_node;
    store
        .mutate(mutation(record::Value::Source(foreign.clone().into()), 0))
        .await
        .unwrap();
    assert!(matches!(
        store
            .bind_job(Submit {
                command_id: id(),
                source_id: foreign.id,
                artifact: "fixture-v1".into(),
                max_file_bytes: 1024,
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));
    remote.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_source_node_required_immutable_and_wrong_node_rejected() {
    let root = tempfile::tempdir().unwrap();
    source_contract(&format!(
        "sqlite:{}",
        root.path().join("source.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_source_node_required_immutable_and_wrong_node_rejected() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    source_contract(&url).await;
}
