//! Real SQLite contracts; synthetic session material only.
use super::*;
use serde_json::{Value, json};
use std::time::Duration;
use weft_storage::Store;
#[path = "../../tests/browser_rule_support/rules.rs"]
mod rules;

const COOKIE: &str = "auth_token=synthetic-browser-secret; ct0=synthetic-csrf";
const UA: &str = "synthetic-browser-agent";

fn id() -> String {
    ::uuid::Uuid::new_v4().to_string()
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

async fn account(store: &ManagementStore, provider: &str, enabled: bool) -> Account {
    let account = Account {
        id: id(),
        provider: provider.into(),
        remote_id: "user-selected-display-identity".into(),
        label: "browser fixture".into(),
        enabled,
        ..Default::default()
    };
    store.mutate(mutation(account.clone(), 0)).await.unwrap();
    account
}

fn request(
    store: &ManagementStore,
    account: &Account,
    a: u64,
    c: u64,
) -> RefreshBrowserCredentialRequest {
    RefreshBrowserCredentialRequest {
        account_id: account.id.clone(),
        expected_node_id: store.node_id.clone(),
        expected_account_revision: a,
        expected_credential_revision: c,
        refresh_json: serde_json::to_vec(&rules::envelope(
            "trove.alpha",
            "fixture-v1",
            json!({
                "cookie":COOKIE,"user_agent":UA
            }),
        ))
        .unwrap(),
        ..Default::default()
    }
}

fn set_material(request: &mut RefreshBrowserCredentialRequest, id: &str, value: Value) {
    let mut envelope: Value = serde_json::from_slice(&request.refresh_json).unwrap();
    let materials = envelope["materials"].as_array_mut().unwrap();
    materials.retain(|material| material["id"] != id);
    if !value.is_null() {
        materials.push(json!({"id":id,"value":{"kind":"text","value":value}}));
    }
    request.refresh_json = serde_json::to_vec(&envelope).unwrap();
}

fn set_session(request: &mut RefreshBrowserCredentialRequest, provider: &str, values: Value) {
    request.refresh_json =
        serde_json::to_vec(&rules::envelope(provider, "fixture-v1", values)).unwrap();
}

async fn refresh_with_rule(
    store: &ManagementStore,
    request: RefreshBrowserCredentialRequest,
) -> Result<CredentialStatus> {
    let input = trove_browser_contract::CredentialRefresh::parse(
        &request.refresh_json,
        trove_browser_contract::unix_ms()?,
    )?;
    let declaration = rules::declaration(&input.provider).validate()?;
    store
        .refresh_browser_credential(&request, &declaration, &input)
        .await
}

#[derive(Clone, PartialEq, Eq)]
struct Saved {
    payload: Option<Vec<u8>>,
    revision: u64,
}
impl std::fmt::Debug for Saved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Saved")
            .field("revision", &self.revision)
            .finish_non_exhaustive()
    }
}
async fn row(store: &ManagementStore, account: &Account) -> Option<Saved> {
    let view = private_read_in(&store.connection, &crate::account_private::key(&account.id))
        .await
        .unwrap();
    (view.phase != PrivatePhase::Missing).then(|| Saved {
        payload: view.ready_payload().map(Vec::from),
        revision: view.revision,
    })
}

async fn payload(store: &ManagementStore, account: &Account) -> Value {
    serde_json::from_slice(&row(store, account).await.unwrap().payload.unwrap()).unwrap()
}

fn state(status: CredentialStatus, present: bool, revision: u64) {
    assert_eq!((status.present, status.revision), (present, revision));
}

async fn rejected(
    store: &ManagementStore,
    account: &Account,
    request: RefreshBrowserCredentialRequest,
    code: connectrpc::ErrorCode,
) {
    let before = row(store, account).await;
    let error = refresh_with_rule(store, request).await.unwrap_err();
    assert_eq!(error.code(), code);
    let visible = format!("{error}; {error:?}");
    assert!(!visible.contains("synthetic-browser"));
    assert!(!visible.contains("synthetic-csrf"));
    assert_eq!(row(store, account).await, before);
}

#[tokio::test]
async fn sqlite_prepare_browser_credential_returns_only_coherent_public_binding() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("binding.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let second_platform = Store::open(&url).await.unwrap();
    let second = ManagementStore::open(&second_platform).await.unwrap();
    let target = account(&store, "trove.alpha", true).await;
    // A different real database cannot supply this Account's projection.
    let foreign_platform = Store::open("sqlite::memory:").await.unwrap();
    let foreign_store = ManagementStore::open(&foreign_platform).await.unwrap();
    foreign_store
        .mutate(mutation(target.clone(), 0))
        .await
        .unwrap();
    foreign_store
        .put_credential(
            &target.id,
            0,
            br#"{"credentials":{"cookie":"synthetic-foreign-secret"}}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();
    let initial = store.prepare_browser_credential(&target.id).await.unwrap();
    assert_eq!(initial.account.into_option().unwrap(), target);
    assert_eq!(initial.account_revision, 1);
    assert_eq!(initial.node_id, platform.identity().await.unwrap());
    state(initial.credential.into_option().unwrap(), false, 0);
    assert!(row(&store, &target).await.is_none());
    refresh_with_rule(&store, request(&store, &target, 1, 0))
        .await
        .unwrap();
    let before = row(&store, &target).await;
    let bound = store.prepare_browser_credential(&target.id).await.unwrap();
    state(bound.credential.clone().into_option().unwrap(), true, 1);
    let visible = serde_json::to_string(&bound).unwrap();
    assert!(!visible.contains("synthetic-browser"));
    assert!(!visible.contains("synthetic-csrf"));
    assert!(!visible.contains("authenticated"));
    assert_eq!(row(&store, &target).await, before);
    assert!(matches!(
        store.prepare_browser_credential(&id()).await,
        Err(Error::NotFound)
    ));
    let other = account(&store, "trove.other", true).await;
    assert_eq!(
        store
            .prepare_browser_credential(&other.id)
            .await
            .unwrap()
            .account
            .into_option()
            .unwrap(),
        other
    );
    // Management's separate contract rejects this Account until a declaration is registered.
    let mut disabled = target.clone();
    disabled.enabled = false;
    store.mutate(mutation(disabled, 1)).await.unwrap();
    assert!(matches!(
        store.prepare_browser_credential(&target.id).await,
        Err(Error::Disabled)
    ));
    store.mutate(mutation(target.clone(), 2)).await.unwrap();

    let tx = store.begin().await.unwrap();
    let metadata_before = ManagementStore::lock(&tx).await.unwrap();
    let reader = second.clone();
    let account_id = target.id.clone();
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut pending = tokio::spawn(async move {
        started.send(()).unwrap();
        reader.prepare_browser_credential(&account_id).await
    });
    ready.await.unwrap();
    tokio::select! {
        result = &mut pending => panic!("prepare escaped metadata lock: {result:?}"),
        _ = tokio::time::sleep(Duration::from_millis(30)) => {}
    }
    let mut record = read(&tx, "account", &target.id).await.unwrap();
    record.revision = 4;
    rows::Entity::update_many()
        .col_expr(rows::Column::Revision, Expr::val(4_i64))
        .col_expr(rows::Column::Payload, Expr::val(encode(&record).unwrap()))
        .filter(rows::Column::Id.eq(&target.id))
        .exec(&tx)
        .await
        .unwrap();
    private_write_in(
        &tx,
        &PrivateWrite {
            key: crate::account_private::key(&target.id),
            command_id: id(),
            expected_revision: 1,
            intent: PrivateIntent::Put(
                br#"{"version":1,"credentials":{"kind":"session","cookie":"new-fixture"}}"#
                    .to_vec(),
            ),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let bound = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(bound.account_revision, 4);
    assert_eq!(bound.account.into_option().unwrap(), target);
    assert_eq!(bound.node_id, store.node_id);
    state(bound.credential.into_option().unwrap(), true, 2);
    assert_eq!(
        metadata::Entity::find_by_id(1)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap(),
        metadata_before
    );
    // Metadata remains non-secret, and the separate database remains unchanged.
    let metadata = private_metadata_in(&store.connection, &crate::account_private::key(&target.id))
        .await
        .unwrap();
    assert_eq!(metadata.revision, 2);
    assert_eq!(metadata.phase, PrivatePhase::Ready);
    assert_eq!(
        foreign_store
            .credential_state(&target.id)
            .await
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        payload(&foreign_store, &target).await["credentials"]["cookie"],
        "synthetic-foreign-secret"
    );
    drop(foreign_store);
    foreign_platform.close().await.unwrap();
    drop(second);
    second_platform.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
    directory.close().unwrap();
}

#[tokio::test]
async fn sqlite_browser_refresh_preserves_configuration_and_tombstone_revision_on_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("refresh.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = account(&store, "trove.alpha", true).await;
    let mut initial = request(&store, &account, 1, 0);
    set_material(
        &mut initial,
        "cookie",
        json!("auth_token=synthetic-initial"),
    );
    set_material(&mut initial, "user_agent", Value::Null);
    state(refresh_with_rule(&store, initial).await.unwrap(), true, 1);
    assert_eq!(
        payload(&store, &account).await,
        json!({
            "version": 1,
            "credentials": {"kind": "session", "cookie": "auth_token=synthetic-initial", "user_agent": null}
        })
    );
    let mut expected = json!({
        "version": 1,
        "credentials": {"kind": "session", "cookie": "auth_token=synthetic-old", "user_agent": "old-agent"},
        "filters": {"include_tags": ["keep"], "tag_match": "exact"},
        "web_base": "https://alpha.example/",
        "static_base": "https://static.alpha.example/",
        "request_interval_ms": 1234,
        "since_id": "9007199254740993"
    });
    store
        .put_credential(
            &account.id,
            1,
            serde_json::to_vec(&expected).unwrap(),
            &::uuid::Uuid::new_v4().to_string(),
        )
        .await
        .unwrap();
    let before_account = store
        .get(Key {
            kind: "account".into(),
            id: account.id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    state(
        refresh_with_rule(&store, request(&store, &account, 1, 2))
            .await
            .unwrap(),
        true,
        3,
    );
    expected["credentials"] = json!({"kind": "session", "cookie": COOKIE, "user_agent": UA});
    assert_eq!(payload(&store, &account).await, expected);
    assert_eq!(
        store
            .get(Key {
                kind: "account".into(),
                id: account.id.clone(),
                ..Default::default()
            })
            .await
            .unwrap(),
        before_account
    );
    state(store.credential_state(&account.id).await.unwrap(), true, 3);
    rejected(
        &store,
        &account,
        request(&store, &account, 1, 2),
        connectrpc::ErrorCode::Aborted,
    )
    .await;
    // Identical canonical material keeps the content revision.
    state(
        refresh_with_rule(&store, request(&store, &account, 1, 3))
            .await
            .unwrap(),
        true,
        3,
    );
    let mut changed_identity = account.clone();
    changed_identity.remote_id = "different-display-identity".into();
    assert!(matches!(
        store.mutate(mutation(changed_identity, 1)).await,
        Err(Error::Conflict)
    ));
    state(
        store
            .delete_credential(&account.id, 3, &::uuid::Uuid::new_v4().to_string())
            .await
            .unwrap(),
        false,
        4,
    );
    rejected(
        &store,
        &account,
        request(&store, &account, 1, 0),
        connectrpc::ErrorCode::Aborted,
    )
    .await;
    rejected(
        &store,
        &account,
        request(&store, &account, 1, 4),
        connectrpc::ErrorCode::FailedPrecondition,
    )
    .await;
    let restored =
        json!({"version":1,"credentials":{"kind":"session","cookie":COOKIE,"user_agent":UA}});
    state(
        store
            .restore_credential(
                &account.id,
                4,
                serde_json::to_vec(&restored).unwrap(),
                &id(),
            )
            .await
            .unwrap(),
        true,
        5,
    );
    assert_eq!(
        payload(&store, &account).await,
        json!({
            "version": 1, "credentials": {"kind": "session", "cookie": COOKIE, "user_agent": UA}
        })
    );
    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    state(store.credential_state(&account.id).await.unwrap(), true, 5);
    assert_eq!(
        payload(&store, &account).await["credentials"]["cookie"],
        COOKIE
    );
    let visible = serde_json::to_string(&(
        store
            .list(Page {
                kind: "account".into(),
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap(),
        store
            .changes(ChangesRequest {
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap(),
        store.credential_state(&account.id).await.unwrap(),
    ))
    .unwrap();
    assert!(!visible.contains("synthetic-browser"));
    assert!(!visible.contains("authenticated"));
    drop(store);
    platform.close().await.unwrap();
    directory.close().unwrap();
}

#[tokio::test]
async fn sqlite_browser_refresh_rejects_wrong_binding_or_session_without_writes() {
    use connectrpc::ErrorCode as C;
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let target = account(&store, "trove.alpha", true).await;
    let disabled = account(&store, "trove.other", false).await;
    let mut disabled_alpha = disabled.clone();
    // Distinct identity keeps the normal uniqueness constraint in force.
    disabled_alpha.id = id();
    disabled_alpha.provider = "trove.alpha".into();
    disabled_alpha.remote_id = id();
    store
        .mutate(mutation(disabled_alpha.clone(), 0))
        .await
        .unwrap();
    rejected(
        &store,
        &disabled,
        request(&store, &disabled, 1, 0),
        C::Aborted,
    )
    .await;
    rejected(
        &store,
        &disabled_alpha,
        request(&store, &disabled_alpha, 1, 0),
        C::FailedPrecondition,
    )
    .await;
    let mut wrong = request(&store, &target, 1, 0);
    wrong.expected_node_id = "other-node".into();
    rejected(&store, &target, wrong, C::Aborted).await;
    let mut unknown = target.clone();
    unknown.id = id();
    let unknown_key = crate::account_private::key(&unknown.id);
    // An unknown Account has no private scope; it is not an existing scope
    // with Missing credentials. The strict row helper only reads real scopes.
    assert!(matches!(
        store.credential_state(&unknown.id).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        private_read_in(&store.connection, &unknown_key).await,
        Err(PrivateError::NotFound)
    ));
    rejected(
        &store,
        &target,
        request(&store, &unknown, 1, 0),
        C::NotFound,
    )
    .await;
    assert!(matches!(
        store.credential_state(&unknown.id).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        private_read_in(&store.connection, &unknown_key).await,
        Err(PrivateError::NotFound)
    ));
    for (a, c) in [(0, 0), (2, 0), (1, 1), (u64::MAX, 0), (1, u64::MAX)] {
        rejected(&store, &target, request(&store, &target, a, c), C::Aborted).await;
    }
    let mut missing = request(&store, &target, 1, 0);
    missing.refresh_json.clear();
    rejected(&store, &target, missing, C::InvalidArgument).await;
    for cookie in [
        "".into(),
        "ct0=synthetic-csrf".into(),
        "auth_token=".into(),
        "auth_token=synthetic; ct0=".into(),
        "auth_token=synthetic;".into(),
        "auth_token=synthetic; auth_token=again".into(),
        "auth_token=synthetic; ct0=a; ct0=b".into(),
        "auth_token=synthetic; other=forbidden".into(),
        "auth_token=synthetic\r\nInjected: value".into(),
        "auth_token=synthetic\0".into(),
        "auth_token=not+allowed".into(),
        "auth_token=synthetic; ct0=not/allowed".into(),
        format!("auth_token={}", "x".repeat(1025)),
        format!("auth_token=synthetic; ct0={}", "x".repeat(1025)),
        format!("auth_token=synthetic{}", " ".repeat(16 * 1024)),
    ] {
        let mut input = request(&store, &target, 1, 0);
        set_material(&mut input, "cookie", json!(cookie));
        rejected(&store, &target, input, C::InvalidArgument).await;
    }
    for ua in [
        "".into(),
        "synthetic-browser\r\nInjected: value".into(),
        "synthetic-browser\t".into(),
        "x".repeat(1025),
    ] {
        let mut input = request(&store, &target, 1, 0);
        set_material(&mut input, "user_agent", json!(ua));
        rejected(&store, &target, input, C::InvalidArgument).await;
    }
    let mut maximum = request(&store, &target, 1, 0);
    set_material(
        &mut maximum,
        "cookie",
        json!(format!(
            "auth_token={}; ct0={}",
            "a".repeat(1024),
            "b".repeat(1024)
        )),
    );
    set_material(&mut maximum, "user_agent", json!("u".repeat(1024)));
    state(refresh_with_rule(&store, maximum).await.unwrap(), true, 1);
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_browser_refresh_refuses_malformed_existing_payloads_and_full_context_overflow() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = account(&store, "trove.alpha", true).await;
    refresh_with_rule(&store, request(&store, &account, 1, 0))
        .await
        .unwrap();
    let malformed = vec![
        vec![0xff], b"not-json".to_vec(), b"[]".to_vec(), b"{}".to_vec(),
        br#"{"version":2,"credentials":{"kind":"session","cookie":"old"}}"#.to_vec(),
        br#"{"version":1.0,"credentials":{"kind":"session","cookie":"old"}}"#.to_vec(),
        br#"{"version":1,"route":{"kind":"direct"},"credentials":{"kind":"session","cookie":"old"}}"#.to_vec(),
        br#"{"version":1,"credentials":{"kind":"token","token":"synthetic-browser-secret"}}"#.to_vec(),
        br#"{"version":1,"credentials":null}"#.to_vec(),
        br#"{"version":1,"credentials":{"kind":"session","cookie":123}}"#.to_vec(),
        br#"{"version":1,"credentials":{"kind":"session","cookie":"old","user_agent":[]}}"#.to_vec(),
        br#"{"version":1,"credentials":{"kind":"session","cookie":"old","token":"synthetic-browser-secret"}}"#.to_vec(),
        vec![b' '; MAX_CONTEXT_BYTES + 1],
    ];
    let mut revision = 1;
    for bytes in malformed {
        let before = row(&store, &account).await;
        // Invalid JSON/route/size is now rejected at the single private authority.
        if json_context(&bytes).is_err() {
            assert!(
                store
                    .put_credential(&account.id, revision, bytes, &id())
                    .await
                    .is_err()
            );
            assert_eq!(row(&store, &account).await, before);
            continue;
        }
        revision = store
            .put_credential(&account.id, revision, bytes, &id())
            .await
            .unwrap()
            .revision;
        state(
            store.credential_state(&account.id).await.unwrap(),
            true,
            revision,
        );
        rejected(
            &store,
            &account,
            request(&store, &account, 1, revision),
            connectrpc::ErrorCode::InvalidArgument,
        )
        .await;
    }
    let mut exact = json!({"version":1,"credentials":{"kind":"session","cookie":COOKIE,"user_agent":UA},"padding":""});
    let remaining = MAX_CONTEXT_BYTES - serde_json::to_vec(&exact).unwrap().len();
    exact["padding"] = json!("p".repeat(remaining));
    let exact_bytes = serde_json::to_vec(&exact).unwrap();
    assert_eq!(exact_bytes.len(), MAX_CONTEXT_BYTES);
    revision = store
        .put_credential(&account.id, revision, exact_bytes, &id())
        .await
        .unwrap()
        .revision;
    state(
        refresh_with_rule(&store, request(&store, &account, 1, revision))
            .await
            .unwrap(),
        true,
        revision,
    );
    assert_eq!(payload(&store, &account).await, exact);
    let mut overflow = request(&store, &account, 1, revision);
    set_material(&mut overflow, "user_agent", json!(format!("{UA}x")));
    rejected(
        &store,
        &account,
        overflow,
        connectrpc::ErrorCode::InvalidArgument,
    )
    .await;
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_browser_refresh_error_log_never_formats_session_material() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let target = account(&store, "trove.alpha", true).await;
    let mut input = request(&store, &target, 1, 0);
    set_material(
        &mut input,
        "cookie",
        json!(format!("{COOKIE}; forbidden=synthetic-browser-secret")),
    );
    let error = refresh_with_rule(&store, input).await.unwrap_err();
    let directory = tempfile::tempdir().unwrap();
    let logging = weft_host_logging::Logging::open(directory.path(), "info").unwrap();
    let failure = tracing::dispatcher::with_default(&logging.dispatch(), || {
        crate::Failure::record(error, "refresh_browser_credential")
    });
    let public = failure.connect_error();
    assert_eq!(public.code, connectrpc::ErrorCode::InvalidArgument);
    assert_eq!(
        public.message,
        Some(format!("operation failed; error_id={}", failure.id))
    );
    logging.close().await.unwrap();
    let text =
        std::fs::read_to_string(directory.path().join(weft_host_logging::ACTIVE_FILE)).unwrap();
    assert!(text.contains("management.invalid"));
    for secret in [COOKIE, UA, "synthetic-browser-secret", "synthetic-csrf"] {
        assert!(!text.contains(secret));
    }
    state(store.credential_state(&target.id).await.unwrap(), false, 0);
    drop(logging);
    directory.close().unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_browser_refresh_serializes_both_revisions_with_original_metadata_lock() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("race.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let second_platform = Store::open(&url).await.unwrap();
    let second = ManagementStore::open(&second_platform).await.unwrap();
    let account = account(&store, "trove.alpha", true).await;
    let (first, other) = tokio::join!(
        refresh_with_rule(&store, request(&store, &account, 1, 0)),
        refresh_with_rule(&second, request(&second, &account, 1, 0)),
    );
    match (first, other) {
        (Ok(winner), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(winner)) => {
            state(winner, true, 1)
        }
        other => panic!("one exact credential CAS winner required: {other:?}"),
    }
    let mut edited = account.clone();
    edited.label = "selected Account changed concurrently".into();
    let (edit, refresh) = tokio::join!(
        store.mutate(mutation(edited.clone(), 1)),
        refresh_with_rule(&second, request(&second, &account, 1, 1)),
    );
    edit.unwrap();
    let mut c = match refresh {
        Ok(status) => {
            state(status, true, 1);
            1
        }
        Err(Error::Conflict) => 1,
        other => panic!("refresh must serialize before or after Account edit: {other:?}"),
    };
    let mut a = 2;
    // Force both race orders: a refresh already waiting for the original lock
    // must observe committed Account, credential, or simultaneous edits.
    for (change_account, change_credential) in [(true, false), (false, true), (true, true)] {
        let tx = store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        let input = request(&second, &account, a, c);
        let writer = second.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let mut pending = tokio::spawn(async move {
            started.send(()).unwrap();
            refresh_with_rule(&writer, input).await
        });
        ready.await.unwrap();
        tokio::select! {
            result = &mut pending => panic!("refresh escaped metadata lock: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
        if change_account {
            a += 1;
            let mut record = read(&tx, "account", &account.id).await.unwrap();
            record.revision = a;
            rows::Entity::update_many()
                .col_expr(rows::Column::Revision, Expr::val(a as i64))
                .col_expr(rows::Column::Payload, Expr::val(encode(&record).unwrap()))
                .filter(rows::Column::Id.eq(&account.id))
                .exec(&tx)
                .await
                .unwrap();
        }
        if change_credential {
            let view = private_read_in(&tx, &crate::account_private::key(&account.id))
                .await
                .unwrap();
            let mut context: Value = serde_json::from_slice(view.ready_payload().unwrap()).unwrap();
            context["fixture_revision"] = json!(c + 1);
            let written = private_write_in(
                &tx,
                &PrivateWrite {
                    key: crate::account_private::key(&account.id),
                    command_id: id(),
                    expected_revision: c,
                    intent: PrivateIntent::Put(serde_json::to_vec(&context).unwrap()),
                },
            )
            .await
            .unwrap();
            assert_eq!(written.revision, c + 1);
            c = written.revision;
        }
        tx.commit().await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), pending)
                .await
                .unwrap()
                .unwrap(),
            Err(Error::Conflict)
        ));
        state(store.credential_state(&account.id).await.unwrap(), true, c);
        assert_eq!(
            payload(&store, &account).await["credentials"]["cookie"],
            COOKIE
        );
    }
    state(
        refresh_with_rule(&store, request(&store, &account, a, c))
            .await
            .unwrap(),
        true,
        c,
    );
    drop(second);
    second_platform.close().await.unwrap();
    drop(store);
    platform.close().await.unwrap();
    directory.close().unwrap();
}

#[tokio::test]
async fn sqlite_cookie_providers_browser_refresh_reuses_original_account_cas_and_payload() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    for (provider, required) in [("trove.beta", "BETA_SESS"), ("trove.gamma", "session_id")] {
        let target = account(&store, provider, true).await;
        let initial = store.prepare_browser_credential(&target.id).await.unwrap();
        assert_eq!(initial.account.into_option().unwrap(), target);
        state(initial.credential.into_option().unwrap(), false, 0);
        let context = json!({"version":1, "credentials":{"kind":"session","cookie":"old-session"},
            "filters":{"include_tags":["preserved"]}});
        store
            .put_credential(
                &target.id,
                0,
                serde_json::to_vec(&context).unwrap(),
                &::uuid::Uuid::new_v4().to_string(),
            )
            .await
            .unwrap();
        let cookie = format!(
            "{required}=synthetic-refreshed; cf_clearance=synthetic; browser_flags={{\"enabled\":true,\"group\":\"fixture\"}}"
        );
        let mut input = request(&store, &target, 1, 1);
        set_session(
            &mut input,
            provider,
            json!({"cookie":cookie,"user_agent":UA}),
        );
        rejected(
            &store,
            &target,
            request(&store, &target, 1, 1),
            connectrpc::ErrorCode::Aborted,
        )
        .await;
        let mut wrong_node = input.clone();
        wrong_node.expected_node_id = "other-owner".into();
        rejected(&store, &target, wrong_node, connectrpc::ErrorCode::Aborted).await;
        let mut wrong_account_revision = input.clone();
        wrong_account_revision.expected_account_revision = 2;
        rejected(
            &store,
            &target,
            wrong_account_revision,
            connectrpc::ErrorCode::Aborted,
        )
        .await;
        let mut no_user_agent = input.clone();
        set_material(&mut no_user_agent, "user_agent", json!(""));
        rejected(
            &store,
            &target,
            no_user_agent,
            connectrpc::ErrorCode::InvalidArgument,
        )
        .await;
        state(
            refresh_with_rule(&store, input.clone()).await.unwrap(),
            true,
            2,
        );
        let saved = payload(&store, &target).await;
        assert_eq!(
            saved["credentials"],
            json!({"kind":"session","cookie":cookie,"user_agent":UA})
        );
        assert_eq!(saved["filters"], context["filters"]);
        // Ordinary account-bound execution reads this same node-local credential row.
        let resolved: Value =
            serde_json::from_slice(&store.credentials(&target.id, provider).await.unwrap())
                .unwrap();
        assert_eq!(resolved, saved);
        assert!(matches!(
            store.credentials(&target.id, "trove.alpha").await,
            Err(Error::Conflict)
        ));
        assert_eq!(
            store
                .prepare_browser_credential(&target.id)
                .await
                .unwrap()
                .account
                .into_option()
                .unwrap(),
            target
        );
        rejected(
            &store,
            &target,
            input.clone(),
            connectrpc::ErrorCode::Aborted,
        )
        .await;
        // A new browser command with identical canonical bytes keeps revision 2.
        input.expected_credential_revision = 2;
        let mut envelope: Value = serde_json::from_slice(&input.refresh_json).unwrap();
        envelope["request_id"] = json!(id());
        input.refresh_json = serde_json::to_vec(&envelope).unwrap();
        state(refresh_with_rule(&store, input).await.unwrap(), true, 2);
    }
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_explicit_browser_sign_in_replaces_anonymous_credentials_only() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let target = account(&store, "trove.beta", true).await;
    let context = json!({"version":1, "credentials":{"kind":"anonymous"}, "api_base":"https://api.beta.example/"});
    store
        .put_credential(
            &target.id,
            0,
            serde_json::to_vec(&context).unwrap(),
            &::uuid::Uuid::new_v4().to_string(),
        )
        .await
        .unwrap();
    let mut input = request(&store, &target, 1, 1);
    set_session(
        &mut input,
        "trove.beta",
        json!({"cookie":"BETA_SESS=synthetic","user_agent":UA}),
    );
    state(refresh_with_rule(&store, input).await.unwrap(), true, 2);
    let saved = payload(&store, &target).await;
    assert_eq!(saved["api_base"], context["api_base"]);
    assert_eq!(saved["credentials"]["kind"], "session");
    drop(store);
    platform.close().await.unwrap();
}

fn additional_material(provider: &str) -> Value {
    match provider {
        "trove.flat-api" => json!({"cookie":"uid=123; uid_sig=synthetic","user_agent":UA}),
        "trove.multi-origin" => {
            json!({"cookie":"member_id=123; pass_hash=synthetic","user_agent":UA})
        }
        "trove.headers" => {
            json!({"authorization":"Token token=synthetic","cookie":null,"client_data":null,"user_agent":UA})
        }
        "trove.identity" => {
            json!({"account_id":"9007199254740993","auth_token":"synthetic","client_id":"synthetic","session_id":"synthetic","check_key":"synthetic","user_agent":UA})
        }
        "trove.cookie-bound" => {
            json!({"cookie":"auth_id=123","auth_id":"123","x_bc":"synthetic","app_token":"synthetic","x_rev":"synthetic","user_agent":UA})
        }
        "trove.bearer" => {
            json!({"device_id":"synthetic","access_token":"synthetic","captcha_token":"synthetic","user_agent":UA})
        }
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn sqlite_additional_provider_dtos_obey_original_account_node_and_revision_cas() {
    use connectrpc::ErrorCode as C;
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    for provider in [
        "trove.flat-api",
        "trove.multi-origin",
        "trove.headers",
        "trove.identity",
        "trove.cookie-bound",
        "trove.bearer",
    ] {
        let target = account(&store, provider, true).await;
        let initial = if provider == "trove.cookie-bound" {
            json!({"version":1,"rule_source":{"url":"https://public.invalid/rules.json","time_unit":"milliseconds","user_id_mode":"session"}})
        } else {
            json!({"version":1})
        };
        store
            .put_credential(
                &target.id,
                0,
                serde_json::to_vec(&initial).unwrap(),
                &::uuid::Uuid::new_v4().to_string(),
            )
            .await
            .unwrap();
        let mut input = request(&store, &target, 1, 1);
        set_session(&mut input, provider, additional_material(provider));
        let mut wrong = input.clone();
        wrong.expected_node_id = "other-node".into();
        rejected(&store, &target, wrong, C::Aborted).await;
        let mut wrong = input.clone();
        wrong.expected_account_revision += 1;
        rejected(&store, &target, wrong, C::Aborted).await;
        let mut wrong = input.clone();
        wrong.expected_credential_revision += 1;
        rejected(&store, &target, wrong, C::Aborted).await;
        rejected(&store, &target, request(&store, &target, 1, 1), C::Aborted).await;
        state(
            refresh_with_rule(&store, input.clone()).await.unwrap(),
            true,
            2,
        );
        rejected(&store, &target, input, C::Aborted).await;
        assert_eq!(
            store
                .prepare_browser_credential(&target.id)
                .await
                .unwrap()
                .account
                .into_option()
                .unwrap(),
            target
        );
    }
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_browser_refresh_preserves_independent_auth_signing_rules_and_exact_site_scope() {
    use connectrpc::ErrorCode as C;
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    for (provider, context) in [
        (
            "trove.multi-origin",
            json!({"version":1,"site":"https://primary.example/","cookie":null,"user_agent":null}),
        ),
        ("trove.cookie-bound", json!({"version":1})),
        (
            "trove.cookie-bound",
            json!({"version":1,"rules":{},"rule_source":{}}),
        ),
        (
            "trove.bearer",
            json!({"version":1,"credentials":{"kind":"password","device_id":"old","username":"fixture","password":"synthetic","client_secret":"synthetic"}}),
        ),
        (
            "trove.bearer",
            json!({"version":1,"credentials":{"kind":"tokens","device_id":"old","refresh_token":"synthetic"}}),
        ),
        (
            "trove.headers",
            json!({"version":1,"api_origin":"https://unrelated.invalid/"}),
        ),
        (
            "trove.identity",
            json!({"version":1,"api_base":"https://unrelated.invalid/"}),
        ),
        (
            "trove.flat-api",
            json!({"version":1,"api_origin":"https://unrelated.invalid/"}),
        ),
    ] {
        let target = Account {
            id: id(),
            provider: provider.into(),
            remote_id: id(),
            label: "Independent fixture".into(),
            enabled: true,
            ..Default::default()
        };
        store.mutate(mutation(target.clone(), 0)).await.unwrap();
        store
            .put_credential(
                &target.id,
                0,
                serde_json::to_vec(&context).unwrap(),
                &::uuid::Uuid::new_v4().to_string(),
            )
            .await
            .unwrap();
        let mut input = request(&store, &target, 1, 1);
        set_session(&mut input, provider, additional_material(provider));
        rejected(&store, &target, input, C::InvalidArgument).await;
        assert_eq!(payload(&store, &target).await, context);
    }
    let non_browser = account(&store, "trove.non-browser", true).await;
    assert_eq!(
        store
            .prepare_browser_credential(&non_browser.id)
            .await
            .unwrap()
            .account
            .into_option()
            .unwrap(),
        non_browser
    );
    // Management rejects browser preparation without an explicit registered declaration.
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_dynamic_browser_fields_validate_before_writing_and_session_capture_expires() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    for provider in [
        "trove.headers",
        "trove.identity",
        "trove.cookie-bound",
        "trove.bearer",
    ] {
        let target = account(&store, provider, true).await;
        let mut material = additional_material(provider);
        match provider {
            "trove.headers" => material["authorization"] = json!("synthetic\r\nheader"),
            "trove.identity" => material["account_id"] = json!("01"),
            "trove.cookie-bound" => material["auth_id"] = json!("124"),
            "trove.bearer" => material["device_id"] = json!("x".repeat(257)),
            _ => unreachable!(),
        }
        let mut input = request(&store, &target, 1, 0);
        set_session(&mut input, provider, material);
        rejected(
            &store,
            &target,
            input,
            connectrpc::ErrorCode::InvalidArgument,
        )
        .await;
        assert!(row(&store, &target).await.is_none());
    }
    let target = account(&store, "trove.session", true).await;
    let now = trove_browser_contract::unix_ms().unwrap();
    let mut input = request(&store, &target, 1, 0);
    set_session(
        &mut input,
        "trove.session",
        json!({
            "secret":"0123456789abcdef",
            "capture":{"version":1,"capture_id":id(),"provider":"session",
                "captured_at_ms":now-60000,"expires_at_ms":now-1,
                "page":{"url":"https://www.session.example/","title":"session capture","source_key":null,
                    "headers":{"origin":"https://www.session.example","values":[
                        {"name":"authorization","value":"Bearer synthetic-token"},
                        {"name":"user-agent","value":UA}]}},"media":[]}
        }),
    );
    rejected(
        &store,
        &target,
        input,
        connectrpc::ErrorCode::InvalidArgument,
    )
    .await;
    assert!(row(&store, &target).await.is_none());
    drop(store);
    platform.close().await.unwrap();
}
