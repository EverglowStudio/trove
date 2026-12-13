use super::*;
use crate::{ManagementStore, api};
use weft_storage::Store;

mod billing;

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
            target_display_name: None,
            target_handle: None,
            paid,
            renews: Some(true),
            renews_at_ms: Some(2_100_000_000_000),
            expires_at_ms: None,
            expires_at_is_charge_time: false,
            state: p::MembershipState::Active,
        },
    }
}

async fn batch_pins(store: &ManagementStore, access: &p::AccountAccess) -> usize {
    let tx = store.begin().await.unwrap();
    let pins = ManagementStore::inventory_batch_pins_in(&tx).await.unwrap();
    tx.commit().await.unwrap();
    pins.into_iter()
        .filter(|(provider, artifact)| {
            provider == &access.provider.provider_id && artifact == &access.provider.artifact
        })
        .count()
}

async fn inventory_contract(url: &str) {
    let original = Store::open(url).await.unwrap();
    let first = ManagementStore::open(&original).await.unwrap();
    let mut alice = account(&first, "alice").await;
    alice.provider.artifact = Uuid::now_v7().to_string();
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
    let mut replacement = alice.clone();
    replacement.provider.artifact = "replacement".into();
    assert!(matches!(
        store
            .begin_inventory(pending, fingerprint, &replacement, COLLECTION)
            .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        store
            .stage_inventory_page(pending, &replacement, vec![annual.clone()])
            .await,
        Err(Error::Conflict)
    ));
    let staged = store.inventory_batch(pending).await.unwrap();
    assert_eq!(staged.artifact, alice.provider.artifact);
    assert_eq!((staged.observed, staged.pages), (1, 1));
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
    assert!(
        admission::complete_inventory(
            &store.connection,
            &alice.account.id.to_string(),
            COLLECTION,
            &alice.provider.provider_id,
        )
        .await
        .unwrap()
    );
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
    // A failed manual refresh can still apply its staged observations.
    assert_eq!(batch_pins(&store, &alice).await, 1);
    store.apply_inventory(partial, 1).await.unwrap();
    assert!(
        !admission::complete_inventory(
            &store.connection,
            &alice.account.id.to_string(),
            COLLECTION,
            &alice.provider.provider_id,
        )
        .await
        .unwrap()
    );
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
    let interrupted = Uuid::now_v7();
    let fingerprint = p::digest(&interrupted).unwrap();
    store
        .begin_inventory(interrupted, fingerprint, &alice, COLLECTION)
        .await
        .unwrap();
    assert_eq!(batch_pins(&store, &alice).await, 2);
    store
        .put_credential(
            &alice.account.id.to_string(),
            1,
            br#"{"version":1,"fixture":true}"#.to_vec(),
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    assert_eq!(batch_pins(&store, &alice).await, 0);
    assert!(matches!(
        store
            .begin_inventory(interrupted, fingerprint, &alice, COLLECTION)
            .await,
        Err(Error::Conflict)
    ));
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

#[tokio::test]
async fn inventory_reader_pins_authority_account_and_collection_across_reopen() {
    use crate::api::InventoryReadPage;
    use weft_account_private::PrivateError;

    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("readers.db").display());
    let core = Store::open(&database).await.unwrap();
    let store = ManagementStore::open(&core).await.unwrap();
    let alice = account(&store, "alice").await;
    let bob = account(&store, "bob").await;
    for (access, collection, plan) in [
        (&alice, COLLECTION, "alice-package"),
        (&alice, "another", "alice-other-collection"),
        (&bob, COLLECTION, "bob-package"),
    ] {
        let batch = Uuid::now_v7();
        store
            .begin_inventory(batch, p::digest(&batch).unwrap(), access, collection)
            .await
            .unwrap();
        store
            .stage_inventory_page(batch, access, vec![membership(plan, Some(true))])
            .await
            .unwrap();
        store.seal_inventory(batch, true, None).await.unwrap();
        store.apply_inventory(batch, 0).await.unwrap();
        store
            .grant_inventory_read(Uuid::now_v7(), access.account.id, collection)
            .await
            .unwrap();
    }
    let credential = store
        .grant_inventory_read(Uuid::now_v7(), alice.account.id, COLLECTION)
        .await
        .unwrap();
    drop(store);
    core.close().await.unwrap();
    let core = Store::open_existing(&database).await.unwrap();
    let store = ManagementStore::open(&core).await.unwrap();
    let request = InventoryReadPage {
        authority: credential.authority,
        account_id: alice.account.id.to_string(),
        collection: COLLECTION.into(),
        limit: 16,
        ..Default::default()
    };
    let rows = store
        .list_inventory_authenticated(request.clone(), &credential.token)
        .await
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, membership("alice-package", Some(true)));
    for other in [
        InventoryReadPage {
            account_id: bob.account.id.to_string(),
            ..request.clone()
        },
        InventoryReadPage {
            collection: "another".into(),
            ..request.clone()
        },
        InventoryReadPage {
            authority: "different-nas".into(),
            ..request.clone()
        },
    ] {
        assert!(matches!(
            store
                .list_inventory_authenticated(other, &credential.token)
                .await,
            Err(Error::Private(PrivateError::PermissionDenied))
        ));
    }
    store
        .revoke_inventory_read(Uuid::now_v7(), alice.account.id, COLLECTION)
        .await
        .unwrap();
    let replacement = store
        .grant_inventory_read(Uuid::now_v7(), alice.account.id, COLLECTION)
        .await
        .unwrap();
    assert!(matches!(
        store
            .list_inventory_authenticated(request.clone(), &credential.token)
            .await,
        Err(Error::Private(PrivateError::PermissionDenied))
    ));
    assert_eq!(
        store
            .list_inventory_authenticated(request, &replacement.token)
            .await
            .unwrap()
            .rows,
        rows
    );
    drop(store);
    core.close().await.unwrap();
}
