use super::*;
use sea_orm::{IntoActiveModel, sea_query::Table};
use weft_storage::Store;

fn id() -> String {
    ::uuid::Uuid::now_v7().to_string()
}

async fn account(store: &ManagementStore) -> String {
    account_for(store, "watch.fixture").await
}

async fn account_for(store: &ManagementStore, provider: &str) -> String {
    let account_id = id();
    store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.clone(),
                        provider: provider.into(),
                        remote_id: id(),
                        label: "Local watch fixture".into(),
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
    account_id
}

#[tokio::test]
async fn enrollment_commits_configuration_only_and_rechecks_concurrent_account_or_binding_edits() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("enrollment.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let anchor_id = account_for(&store, "anchor.fixture").await;
    let anchor = store
        .put_browser_watch_binding(binding(&anchor_id), 0)
        .await
        .unwrap();
    let target = account_for(&store, "new.fixture").await;
    let snapshot = store.browser_enrollment_snapshot().await.unwrap();
    let credential = store.credential_state(&target).await.unwrap();
    let page = ChangesRequest {
        limit: MAX_PAGE,
        ..Default::default()
    };
    let changes = store.changes(page.clone()).await.unwrap();
    let mut new = binding(&target);
    new.browser_id = anchor.binding.browser_id.clone();
    let enrolled = store
        .enroll_browser_watch(&snapshot, new.clone())
        .await
        .unwrap();
    assert_eq!(enrolled.revision, 1);
    assert_eq!(store.credential_state(&target).await.unwrap(), credential);
    assert_eq!(store.changes(page).await.unwrap(), changes);
    assert!(matches!(
        store.enroll_browser_watch(&snapshot, new).await,
        Err(Error::Conflict)
    ));

    let second = account_for(&store, "second.fixture").await;
    let snapshot = store.browser_enrollment_snapshot().await.unwrap();
    let mut new = binding(&second);
    new.browser_id = anchor.binding.browser_id.clone();
    account_for(&store, "second.fixture").await;
    assert!(matches!(
        store.enroll_browser_watch(&snapshot, new).await,
        Err(Error::Conflict)
    ));

    let third = account_for(&store, "third.fixture").await;
    let snapshot = store.browser_enrollment_snapshot().await.unwrap();
    let mut new = binding(&third);
    new.browser_id = anchor.binding.browser_id.clone();
    let mut disabled = anchor.binding;
    disabled.enabled = false;
    store.put_browser_watch_binding(disabled, 1).await.unwrap();
    assert!(matches!(
        store.enroll_browser_watch(&snapshot, new).await,
        Err(Error::Conflict)
    ));
    assert_eq!(store.list_browser_watch_bindings().await.unwrap().len(), 2);
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn rebinding_enrollment_preserves_identity_and_credentials_with_revision_cas() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("rebinding.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account_id = account(&store).await;
    let old = store
        .put_browser_watch_binding(binding(&account_id), 0)
        .await
        .unwrap();
    let payload = br#"{"credentials":{"cookie":"synthetic-rebinding-secret"}}"#;
    let credential = store
        .put_credential(&account_id, 0, payload.to_vec(), &id())
        .await
        .unwrap();
    let page = ChangesRequest {
        limit: MAX_PAGE,
        ..Default::default()
    };
    let changes = store.changes(page.clone()).await.unwrap();
    let snapshot = store.browser_enrollment_snapshot().await.unwrap();
    assert!(snapshot.candidates().is_empty());
    assert_eq!(snapshot.rebind_candidates().len(), 1);
    assert_eq!(snapshot.rebind_candidates()[0].id, account_id);
    let mut new = old.binding.clone();
    new.tab_id = 2;
    new.page_url = "https://watch.example/current".into();
    assert!(snapshot.admits(&new));
    assert_eq!(snapshot.admission_revision(&new), Some(old.revision));
    let rebound = store
        .enroll_browser_watch(&snapshot, new.clone())
        .await
        .unwrap();
    assert_eq!(
        rebound,
        BrowserWatchBindingRecord {
            binding: new.clone(),
            revision: old.revision + 1,
        }
    );
    assert!(matches!(
        store.enroll_browser_watch(&snapshot, new).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        store.credential_state(&account_id).await.unwrap(),
        credential
    );
    assert_eq!(store.changes(page.clone()).await.unwrap(), changes);
    drop(store);
    platform.close().await.unwrap();

    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        store.list_browser_watch_bindings().await.unwrap(),
        vec![rebound]
    );
    assert_eq!(
        store.credential_state(&account_id).await.unwrap(),
        credential
    );
    assert_eq!(store.changes(page).await.unwrap(), changes);
    let private = private_read_in(&store.connection, &crate::account_private::key(&account_id))
        .await
        .unwrap();
    assert_eq!(private.ready_payload(), Some(payload.as_slice()));
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn rebinding_enrollment_cannot_override_manual_edits_or_disabled_bindings() {
    for disable in [false, true] {
        let platform = Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let account_id = account(&store).await;
        let old = store
            .put_browser_watch_binding(binding(&account_id), 0)
            .await
            .unwrap();
        let snapshot = store.browser_enrollment_snapshot().await.unwrap();
        let credential = store.credential_state(&account_id).await.unwrap();
        let page = ChangesRequest {
            limit: MAX_PAGE,
            ..Default::default()
        };
        let changes = store.changes(page.clone()).await.unwrap();
        let mut discovered = old.binding.clone();
        discovered.tab_id = 2;
        discovered.page_url = "https://watch.example/discovered".into();
        assert_eq!(snapshot.admission_revision(&discovered), Some(old.revision));
        let mut manual = old.binding;
        if disable {
            manual.enabled = false;
        } else {
            manual.tab_id = 3;
            manual.page_url = "https://watch.example/manual".into();
        }
        let edited = store
            .put_browser_watch_binding(manual, old.revision)
            .await
            .unwrap();
        assert_eq!(edited.revision, old.revision + 1);
        assert!(matches!(
            store
                .enroll_browser_watch(&snapshot, discovered.clone())
                .await,
            Err(Error::Conflict)
        ));
        if disable {
            let current = store.browser_enrollment_snapshot().await.unwrap();
            assert!(current.candidates().is_empty());
            assert!(current.rebind_candidates().is_empty());
            assert!(!current.admits(&discovered));
            assert_eq!(current.admission_revision(&discovered), None);
            assert!(matches!(
                store.enroll_browser_watch(&current, discovered).await,
                Err(Error::Conflict)
            ));
        }
        assert_eq!(
            store.list_browser_watch_bindings().await.unwrap(),
            vec![edited]
        );
        assert_eq!(
            store.credential_state(&account_id).await.unwrap(),
            credential
        );
        assert_eq!(store.changes(page).await.unwrap(), changes);
        drop(store);
        platform.close().await.unwrap();
    }
}

fn binding(account_id: &str) -> BrowserWatchBinding {
    BrowserWatchBinding {
        binding_id: id(),
        account_id: account_id.into(),
        browser_id: id(),
        tab_id: 1,
        page_url: "https://watch.example/account".into(),
        extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        enabled: true,
    }
}

#[tokio::test]
async fn configuration_cas_survives_reopen_without_changing_credentials_or_account_feed() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("watch.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account_id = account(&store).await;
    let payload = br#"{"credentials":{"cookie":"synthetic-watch-secret"}}"#;
    let credential = store
        .put_credential(&account_id, 0, payload.to_vec(), &id())
        .await
        .unwrap();
    let page = ChangesRequest {
        limit: MAX_PAGE,
        ..Default::default()
    };
    let before = store.changes(page.clone()).await.unwrap();
    let config = binding(&account_id);
    let first = store
        .put_browser_watch_binding(config.clone(), 0)
        .await
        .unwrap();
    assert_eq!(first.revision, 1);
    assert_eq!(first.binding, config);
    assert_eq!(
        store
            .put_browser_watch_binding(config.clone(), 1)
            .await
            .unwrap(),
        first
    );
    assert!(matches!(
        store.put_browser_watch_binding(config.clone(), 0).await,
        Err(Error::Conflict)
    ));
    let mut disabled = config;
    disabled.enabled = false;
    let updated = store.put_browser_watch_binding(disabled, 1).await.unwrap();
    assert_eq!(updated.revision, 2);
    assert_eq!(store.changes(page.clone()).await.unwrap(), before);
    assert_eq!(
        store.credential_state(&account_id).await.unwrap(),
        credential
    );
    let private = private_read_in(&store.connection, &crate::account_private::key(&account_id))
        .await
        .unwrap();
    assert_eq!(private.ready_payload(), Some(payload.as_slice()));
    let listed = store.list_browser_watch_bindings().await.unwrap();
    assert_eq!(listed, vec![updated.clone()]);
    assert!(
        !serde_json::to_string(&listed)
            .unwrap()
            .contains("synthetic-watch-secret")
    );
    ManagementStore::check_offline(&store.connection)
        .await
        .unwrap();
    drop(store);
    platform.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&reopened).await.unwrap();
    assert_eq!(
        store.list_browser_watch_bindings().await.unwrap(),
        vec![updated]
    );
    assert_eq!(store.changes(page).await.unwrap(), before);
    drop(store);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn disabled_bindings_count_toward_sixteen_and_overflow_is_never_hidden() {
    assert_eq!(MAX_BINDINGS, 16);
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("watch-capacity.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account_id = account(&store).await;
    let mut expected = Vec::new();
    for _ in 0..MAX_BINDINGS {
        let mut config = binding(&account_id);
        config.enabled = false;
        expected.push(store.put_browser_watch_binding(config, 0).await.unwrap());
        if expected.len() == 11 {
            expected.sort_by(|a, b| a.binding.binding_id.cmp(&b.binding.binding_id));
            assert_eq!(store.list_browser_watch_bindings().await.unwrap(), expected);
        }
    }
    expected.sort_by(|a, b| a.binding.binding_id.cmp(&b.binding.binding_id));
    assert_eq!(store.list_browser_watch_bindings().await.unwrap(), expected);
    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(store.list_browser_watch_bindings().await.unwrap(), expected);
    assert!(matches!(
        store
            .put_browser_watch_binding(binding(&account_id), 0)
            .await,
        Err(Error::Capacity)
    ));
    assert_eq!(store.list_browser_watch_bindings().await.unwrap(), expected);
    let mut changed = expected[0].binding.clone();
    changed.page_url = "https://watch.example/rebound".into();
    expected[0] = store.put_browser_watch_binding(changed, 1).await.unwrap();
    assert_eq!(store.list_browser_watch_bindings().await.unwrap(), expected);
    // A corrupt physical table cannot turn the public complete list into a page.
    let mut overflow = watch::Entity::find_by_id(&expected[0].binding.binding_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    overflow.binding_id = Set(id());
    overflow.browser_id = Set(id());
    watch::Entity::insert(overflow)
        .exec_without_returning(&store.connection)
        .await
        .unwrap();
    assert!(matches!(
        store.list_browser_watch_bindings().await,
        Err(Error::Schema)
    ));
    assert!(matches!(
        ManagementStore::check_offline(&store.connection).await,
        Err(Error::Schema)
    ));
    assert!(matches!(
        ManagementStore::open(&platform).await,
        Err(Error::Schema)
    ));
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn configuration_requires_existing_accounts_and_one_identity_and_extension_per_profile() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let missing = binding(&id());
    assert!(matches!(
        store.put_browser_watch_binding(missing.clone(), 0).await,
        Err(Error::NotFound)
    ));
    assert!(
        store
            .list_browser_watch_bindings()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        read(&store.connection, "account", &missing.account_id).await,
        Err(Error::NotFound)
    ));
    let a = account(&store).await;
    let b = account(&store).await;
    let mut first = binding(&a);
    first.enabled = false;
    store
        .put_browser_watch_binding(first.clone(), 0)
        .await
        .unwrap();
    let mut duplicate = first.clone();
    duplicate.binding_id = id();
    assert!(matches!(
        store.put_browser_watch_binding(duplicate, 0).await,
        Err(Error::Conflict)
    ));
    let mut second = binding(&b);
    second.browser_id.clone_from(&first.browser_id);
    second.extension_origin = "chrome-extension://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into();
    assert!(matches!(
        store.put_browser_watch_binding(second.clone(), 0).await,
        Err(Error::Conflict)
    ));
    second.extension_origin.clone_from(&first.extension_origin);
    store
        .put_browser_watch_binding(second.clone(), 0)
        .await
        .unwrap();
    // Tombstones never prevent an explicit local disable and are not restored.
    let deleted = store.delete_credential(&b, 0, &id()).await.unwrap();
    second.enabled = false;
    store.put_browser_watch_binding(second, 1).await.unwrap();
    assert_eq!(store.credential_state(&b).await.unwrap(), deleted);
    assert_eq!(store.list_browser_watch_bindings().await.unwrap().len(), 2);
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn current_schema_requires_watch_table_without_repair() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        metadata::Entity::find_by_id(1)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap()
            .schema_version,
        crate::store::schema::MANAGEMENT_SCHEMA_VERSION
    );
    store
        .connection
        .execute(Table::drop().table(watch::Entity))
        .await
        .unwrap();
    assert!(matches!(
        ManagementStore::open(&platform).await,
        Err(Error::Schema)
    ));
    assert!(matches!(
        ManagementStore::check_offline(&store.connection).await,
        Err(Error::Schema)
    ));
    assert!(watch::Entity::find().all(&store.connection).await.is_err());
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_configuration_cas_uses_original_owner_after_commit_only() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("watch-owner.db").display());
    let platform = Store::open(&url).await.unwrap();
    let mut store = ManagementStore::open(&platform).await.unwrap();
    let account_id = account(&store).await;
    let other_platform = Store::open(&url).await.unwrap();
    let other = ManagementStore::open(&other_platform).await.unwrap();
    let owner = weft_core::service::Owner::open(&url).await.unwrap();
    store.attach_owner(&owner);
    let mut changed = owner.changes();
    changed.borrow_and_update().as_ref().unwrap();
    let config = binding(&account_id);
    let initial = store
        .put_browser_watch_binding(config.clone(), 0)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), changed.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        other.list_browser_watch_bindings().await.unwrap(),
        vec![initial]
    );
    let mut a = config.clone();
    a.page_url = "https://watch.example/a".into();
    let mut b = config;
    b.page_url = "https://watch.example/b".into();
    match tokio::join!(
        store.put_browser_watch_binding(a, 1),
        other.put_browser_watch_binding(b, 1)
    ) {
        (Ok(winner), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(winner)) => {
            assert_eq!(winner.revision, 2)
        }
        result => panic!("expected one configuration CAS winner: {result:?}"),
    }
    owner.close().await.unwrap();
    let current = other.list_browser_watch_bindings().await.unwrap().remove(0);
    // A no-op never tries to wake the closed owner.
    assert_eq!(
        store
            .put_browser_watch_binding(current.binding.clone(), 2)
            .await
            .unwrap(),
        current
    );
    let mut update = current.binding;
    update.page_url = "https://watch.example/after-close".into();
    assert!(matches!(
        store.put_browser_watch_binding(update.clone(), 2).await,
        Err(Error::PrivateWake(_))
    ));
    // Invalidation failure remains typed; the already committed CAS is not hidden.
    assert_eq!(
        other.list_browser_watch_bindings().await.unwrap(),
        vec![BrowserWatchBindingRecord {
            binding: update,
            revision: 3
        }]
    );
    drop(changed);
    drop(owner);
    drop(other);
    other_platform.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}
