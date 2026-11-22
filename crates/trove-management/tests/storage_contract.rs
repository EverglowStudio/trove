#![cfg(unix)]
use trove_management::{Error, ManagementStore, api::*};
use weft_storage::Store;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn account(id: String, remote: String) -> Mutation {
    Mutation {
        command_id: self::id(),
        record: Some(Record {
            value: Some(record::Value::Account(
                Account {
                    id,
                    provider: "fixture".into(),
                    remote_id: remote,
                    label: "account".into(),
                    enabled: true,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn sqlite_reopen_receipts_credentials_and_business_change_replay() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("management.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account_id = id();
    let command = account(account_id.clone(), "remote-42".into());
    let receipt = store.mutate(command.clone()).await.unwrap();
    assert_eq!(receipt.record.revision, 1);
    assert!(!receipt.duplicate);
    store
        .put_credential(
            &account_id,
            0,
            br#"{"credentials":{"token":"private-fixture-only"}}"#.to_vec(),
            &::uuid::Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    let changes = store
        .changes(ChangesRequest {
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(changes.changes.len(), 1);
    assert!(
        !serde_json::to_string(&changes)
            .unwrap()
            .contains("private-fixture-only")
    );
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let replica = ManagementStore::open(&remote).await.unwrap();
    let imported = replica
        .mutate(changes.changes[0].mutation.clone().into_option().unwrap())
        .await
        .unwrap();
    assert_eq!(imported.record, receipt.record);
    let missing = replica.credential_state(&account_id).await.unwrap();
    assert!(!missing.present);
    assert_eq!(missing.revision, 0);
    assert_eq!(missing.phase, CredentialPhase::Missing);
    drop(replica);
    remote.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let state = store.credential_state(&account_id).await.unwrap();
    assert!(state.present);
    assert_eq!(state.revision, 1);
    let duplicate = store.mutate(command.clone()).await.unwrap();
    assert!(duplicate.duplicate);
    assert_eq!(duplicate.sequence, receipt.sequence);
    let mut changed = command.clone();
    changed.expected_revision = 1;
    assert!(matches!(store.mutate(changed).await, Err(Error::Conflict)));
    let deleted = store
        .delete_credential(&account_id, 1, &::uuid::Uuid::now_v7().to_string())
        .await
        .unwrap();
    assert!(!deleted.present);
    assert_eq!(deleted.revision, 2);
    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(store.credential_state(&account_id).await.unwrap(), deleted);
    assert!(matches!(
        store
            .put_credential(
                &account_id,
                0,
                b"{}".to_vec(),
                &::uuid::Uuid::now_v7().to_string()
            )
            .await,
        Err(Error::Private(
            weft_storage::account_private::PrivateError::Conflict
        ))
    ));
    assert_eq!(
        store
            .restore_credential(
                &account_id,
                2,
                b"{}".to_vec(),
                &::uuid::Uuid::now_v7().to_string()
            )
            .await
            .unwrap()
            .revision,
        3
    );
    drop(store);
    platform.close().await.unwrap();
}

async fn revision_race(url: &str) {
    let platform = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account_id = id();
    let original = account(account_id.clone(), id());
    store.mutate(original.clone()).await.unwrap();
    let second_platform = Store::open(url).await.unwrap();
    let second = ManagementStore::open(&second_platform).await.unwrap();
    let mut a = original.clone();
    a.command_id = id();
    a.expected_revision = 1;
    let mut b = a.clone();
    b.command_id = id();
    if let Some(record::Value::Account(value)) = b.record.get_or_insert_default().value.as_mut() {
        value.label = "other update".into();
    }
    let (a_result, b_result) = tokio::join!(store.mutate(a), second.mutate(b));
    assert_ne!(a_result.is_ok(), b_result.is_ok());
    assert!(matches!(
        a_result.as_ref().err().or(b_result.as_ref().err()),
        Some(Error::Conflict)
    ));
    assert_eq!(
        store
            .get(Key {
                kind: "account".into(),
                id: account_id,
                ..Default::default()
            })
            .await
            .unwrap()
            .revision,
        2
    );
    // Both pools must see the same initial receipt, even when admission races.
    let replay = account(id(), id());
    let (left, right) = tokio::join!(store.mutate(replay.clone()), second.mutate(replay.clone()));
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left.duplicate, right.duplicate);
    assert_eq!(left.sequence, right.sequence);
    assert_eq!(left.record, right.record);
    let conflict = Mutation {
        command_id: replay.command_id,
        ..account(id(), id())
    };
    assert!(matches!(
        second.mutate(conflict).await,
        Err(Error::Conflict)
    ));
    let first = account(id(), id());
    let other = Mutation {
        command_id: first.command_id.clone(),
        ..account(id(), id())
    };
    let (left, right) = tokio::join!(store.mutate(first.clone()), second.mutate(other.clone()));
    let (winner, rejected, receipt) = match (left, right) {
        (Ok(receipt), Err(Error::Conflict)) => (first, other, receipt),
        (Err(Error::Conflict), Ok(receipt)) => (other, first, receipt),
        _ => panic!("one command digest must own the receipt"),
    };
    assert!(!receipt.duplicate);
    let replay = second.mutate(winner).await.unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.sequence, receipt.sequence);
    assert!(matches!(store.mutate(rejected).await, Err(Error::Conflict)));
    let natural_key = *blake3::hash(original.command_id.as_bytes()).as_bytes();
    assert!(matches!(
        store.lookup_named_uuid(natural_key).await,
        Err(Error::NotFound)
    ));
    let (left, right) = tokio::join!(
        store.reserve_named_uuid(natural_key),
        second.reserve_named_uuid(natural_key),
    );
    let reserved = left.unwrap();
    assert_eq!(right.unwrap(), reserved);
    assert_eq!(
        ::uuid::Uuid::parse_str(&reserved)
            .unwrap()
            .get_version_num(),
        7
    );
    assert_eq!(
        second.lookup_named_uuid(natural_key).await.unwrap(),
        reserved
    );
    // A reused provider remote identity cannot silently become another entity.
    let Some(record::Value::Account(value)) = original.record.into_option().unwrap().value else {
        unreachable!()
    };
    assert!(matches!(
        store.mutate(account(id(), value.remote_id)).await,
        Err(Error::Conflict)
    ));
    drop(second);
    second_platform.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
    let reopened = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&reopened).await.unwrap();
    assert_eq!(
        store.lookup_named_uuid(natural_key).await.unwrap(),
        reserved
    );
    drop(store);
    reopened.close().await.unwrap();
}
#[tokio::test]
async fn sqlite_separate_pools_serialize_exact_revision_and_identity() {
    let root = tempfile::tempdir().unwrap();
    revision_race(&format!("sqlite:{}", root.path().join("race.db").display())).await;
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_separate_pools_serialize_exact_revision_and_identity() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    revision_race(&url).await;
}

#[tokio::test]
async fn bounded_uuid_pages_and_association_conflict_rollback() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let mut expected = Vec::new();
    for _ in 0..7 {
        let account_id = id();
        expected.push(account_id.clone());
        store.mutate(account(account_id, id())).await.unwrap();
    }
    expected.sort();
    let mut actual = Vec::new();
    let mut after = String::new();
    loop {
        let page = store
            .list(Page {
                kind: "account".into(),
                limit: 2,
                after,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(page.records.len() <= 2);
        for value in page.records {
            let Some(record::Value::Account(account)) = value.value else {
                unreachable!()
            };
            actual.push(account.id);
        }
        after = page.next;
        if after.is_empty() {
            break;
        }
    }
    assert_eq!(actual, expected);
    for limit in [0, 129] {
        assert!(
            store
                .list(Page {
                    kind: "account".into(),
                    limit,
                    ..Default::default()
                })
                .await
                .is_err()
        );
    }
    let bad_id = id();
    let mutation = Mutation {
        command_id: id(),
        record: Some(Record {
            value: Some(record::Value::Association(
                Association {
                    id: bad_id.clone(),
                    subscription_id: id(),
                    source_id: id(),
                    enabled: true,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert!(matches!(store.mutate(mutation).await, Err(Error::NotFound)));
    assert!(matches!(
        store
            .get(Key {
                kind: "association".into(),
                id: bad_id,
                ..Default::default()
            })
            .await,
        Err(Error::NotFound)
    ));
    let changes = store
        .changes(ChangesRequest {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(changes.changes.len(), 7);
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn existing_schema_is_rejected_without_repair_and_context_is_not_business_data() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, Query},
    };
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account_id = id();
    store
        .mutate(account(account_id.clone(), id()))
        .await
        .unwrap();
    assert!(
        store
            .put_credential(
                &account_id,
                0,
                br#"{"route":{"kind":"direct"}}"#.to_vec(),
                &::uuid::Uuid::now_v7().to_string()
            )
            .await
            .is_err()
    );
    assert!(
        store
            .put_credential(
                &account_id,
                0,
                vec![b' '; 65537],
                &::uuid::Uuid::now_v7().to_string()
            )
            .await
            .is_err()
    );
    platform
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("trove_management_metadata"))
                .value(Alias::new("schema_version"), Expr::val(0)),
        )
        .await
        .unwrap();
    assert!(matches!(
        ManagementStore::open(&platform).await,
        Err(Error::Schema)
    ));
    assert_eq!(
        store
            .get(Key {
                kind: "account".into(),
                id: account_id,
                ..Default::default()
            })
            .await
            .unwrap()
            .revision,
        1
    );
    drop(store);
    platform.close().await.unwrap();
}
