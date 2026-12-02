use super::*;
use crate::{ManagementStore, api};
use weft_storage::Store;

const COLLECTION: &str = "subscriptions";

fn reference(format: &str, key: &str) -> p::TypedRef {
    p::TypedRef {
        format: p::Format {
            name: format.into(),
            version: 1,
        },
        key: key.into(),
    }
}

async fn account(store: &ManagementStore, remote: &str) -> p::AccountAccess {
    let id = Uuid::now_v7();
    let provider = "fixture";
    store
        .mutate(api::Mutation {
            command_id: Uuid::now_v7().to_string(),
            record: Some(api::Record {
                value: Some(api::record::Value::Account(
                    api::Account {
                        id: id.to_string(),
                        provider: provider.into(),
                        remote_id: remote.into(),
                        label: "Fixture account".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .put_credential(
            &id.to_string(),
            0,
            br#"{"version":1}"#.to_vec(),
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    p::AccountAccess {
        account: p::RecordRef { id, revision: 1 },
        remote_account: reference("fixture.account", remote),
        provider: p::ProviderIdentity {
            provider_id: provider.into(),
            artifact: "test".into(),
        },
        credential_revision: 1,
    }
}

fn membership(plan: &str, paid: Option<bool>) -> p::InventoryObservation {
    p::InventoryObservation::Membership {
        membership: p::Membership {
            key: p::MembershipKey {
                target: reference("fixture.creator", "one-creator"),
                plan: reference("fixture.package", plan),
            },
            label: plan.into(),
            paid,
            renews: Some(true),
            renews_at_ms: Some(2_100_000_000_000),
            expires_at_ms: None,
            state: p::MembershipState::Active,
        },
    }
}

async fn inventory_contract(url: &str) {
    let original = Store::open(url).await.unwrap();
    let first = ManagementStore::open(&original).await.unwrap();
    let alice = account(&first, "alice").await;
    let bob = account(&first, "bob").await;
    let monthly = membership("monthly", Some(true));
    let annual = membership("annual", None);
    let pending = Uuid::now_v7();
    let fingerprint = p::digest(&pending).unwrap();
    assert!(
        first
            .begin_inventory(pending, fingerprint, &alice, COLLECTION)
            .await
            .unwrap()
            .1
    );
    first
        .stage_inventory_page(pending, &alice, vec![monthly.clone()])
        .await
        .unwrap();
    assert_eq!(first.inventory_batch(pending).await.unwrap().observed, 1);
    drop(first);
    original.close().await.unwrap();

    let reopened = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&reopened).await.unwrap();
    let (batch, started) = store
        .begin_inventory(pending, fingerprint, &alice, COLLECTION)
        .await
        .unwrap();
    assert!(started && batch.observed == 0);
    for row in [monthly.clone(), annual.clone(), monthly.clone()] {
        store
            .stage_inventory_page(pending, &alice, vec![row])
            .await
            .unwrap();
    }
    let batch = store.seal_inventory(pending, true, None).await.unwrap();
    assert_eq!((batch.pages, batch.observed), (3, 2));
    let preview = store.preview_inventory(pending, 0, None, 1).await.unwrap();
    assert_eq!(preview.changes[0].kind, ChangeKind::Added);
    assert!(preview.next.is_some());
    let finished = store.apply_inventory(pending, 0).await.unwrap();
    assert_eq!(finished.applied_revision, Some(1));
    assert_eq!(store.apply_inventory(pending, 0).await.unwrap(), finished);
    assert!(matches!(
        store.preview_inventory(pending, 0, None, 1).await,
        Err(Error::Conflict)
    ));
    assert!(
        store
            .list_inventory(bob.account.id, COLLECTION, None, 16)
            .await
            .unwrap()
            .rows
            .is_empty()
    );

    let partial = Uuid::now_v7();
    store
        .begin_inventory(partial, p::digest(&partial).unwrap(), &alice, COLLECTION)
        .await
        .unwrap();
    store
        .stage_inventory_page(partial, &alice, vec![annual])
        .await
        .unwrap();
    store
        .seal_inventory(partial, false, Some("unavailable"))
        .await
        .unwrap();
    store.apply_inventory(partial, 1).await.unwrap();
    let present = store
        .list_inventory(alice.account.id, COLLECTION, None, 16)
        .await
        .unwrap();
    assert_eq!(present.rows.len(), 2);
    assert!(present.rows.iter().all(|row| row.present));
    assert!(present.rows.iter().any(|row| row.value == monthly));

    let empty = Uuid::now_v7();
    store
        .begin_inventory(empty, p::digest(&empty).unwrap(), &alice, COLLECTION)
        .await
        .unwrap();
    store
        .stage_inventory_page(empty, &alice, vec![])
        .await
        .unwrap();
    store.seal_inventory(empty, true, None).await.unwrap();
    store
        .put_credential(
            &alice.account.id.to_string(),
            1,
            br#"{"version":1,"fixture":true}"#.to_vec(),
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    assert!(matches!(
        store.apply_inventory(empty, 2).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        store
            .list_inventory(alice.account.id, COLLECTION, None, 16)
            .await
            .unwrap(),
        present
    );
    drop(store);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_inventory_reopens_and_preserves_private_package_attributes() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("inventory.db").display());
    Box::pin(inventory_contract(&database)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_inventory_reopens_and_preserves_private_package_attributes() {
    let database = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    Store::migrate(&database).await.unwrap();
    Box::pin(inventory_contract(&database)).await;
}
