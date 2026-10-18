//! First and rebound watches use the authorized profile and real Account/store CAS.
//! Only browser tab metadata and collected session material are synthetic.

use super::*;

const FLAT: &str = "trove.flat-api";
const FLAT_PAGE: &str = "https://flat.example/en/";

fn last_enrollment(fixture: &Fixture, account: &api::Account) -> api::BrowserEnrollmentObservation {
    let last = fixture
        .management
        .browser_watch_live_status()
        .last_enrollment
        .into_option()
        .unwrap();
    assert_eq!(last.account_id, account.id);
    assert_eq!(last.provider, FLAT);
    last
}

async fn register_flat(fixture: &mut Fixture) {
    fixture.providers.push(
        provider::Registered::start(
            &fixture.management,
            fixture.root.path(),
            FLAT,
            "fixture-v1",
            Some(rules::declaration(FLAT)),
        )
        .await,
    );
}

async fn fixture() -> Fixture {
    let mut fixture = Fixture::open().await;
    register_flat(&mut fixture).await;
    fixture
}

async fn add_account(fixture: &Fixture) -> api::Account {
    let account = api::Account {
        id: id(),
        provider: FLAT.into(),
        remote_id: id(),
        label: "New synthetic flat-api account".into(),
        enabled: true,
        ..Default::default()
    };
    fixture
        .management
        .store
        .mutate(api::Mutation {
            command_id: id(),
            record: Some(api::Record {
                value: Some(api::record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    account
}

async fn discovery(browser: &mut Browser) -> Value {
    let request = browser.next().await;
    let declaration = rules::declaration(FLAT);
    // Exact metadata-only shape: no Account identity, credential target or payload.
    assert_eq!(
        request,
        json!({
            "version":1,
            "type":"credential_tabs",
            "request_id":request["request_id"],
            "rule_ref":declaration.rule_ref("fixture-v1").unwrap(),
            "collection":declaration.collection,
            "expires_at_ms":request["expires_at_ms"],
        })
    );
    uuid::Uuid::parse_str(request["request_id"].as_str().unwrap()).unwrap();
    assert!(request["expires_at_ms"].as_u64().unwrap() > unix_ms().unwrap());
    request
}

async fn tabs(browser: &mut Browser, request: &Value, matches: &[(u64, &str)]) {
    let tabs: Vec<_> = matches
        .iter()
        .map(|(tab_id, page_url)| json!({"tab_id":tab_id,"page_url":page_url,"selected":false}))
        .collect();
    browser
        .send(json!({
            "version":1,"type":"result","request_id":request["request_id"],
            "result":{"type":"credential_tabs","tabs":tabs},
        }))
        .await;
}

async fn missing(fixture: &Fixture, account: &api::Account) {
    let credential = fixture
        .management
        .store
        .credential_state(&account.id)
        .await
        .unwrap();
    assert_eq!(credential.phase, api::CredentialPhase::Missing);
    assert_eq!(credential.revision, 0);
}

async fn saved_alpha_watch(
    browser: &mut Browser,
    session: &AutomaticSession,
    alpha: &BrowserWatchBindingRecord,
) -> Value {
    let watch = browser.watch().await;
    let bindings = watch["bindings"].as_array().unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0]["binding_id"], alpha.binding.binding_id);
    let capture = browser.next().await;
    assert_eq!(capture["target"]["provider"], "trove.alpha");
    assert_eq!(capture["target"]["account_id"], alpha.binding.account_id);
    browser.credentials(&capture, "existing").await;
    state(session, |snapshot| {
        snapshot.bindings.iter().any(|binding| {
            binding.binding == *alpha
                && matches!(binding.collection, Collection::Saved)
                && binding.credential.as_ref().is_some_and(|credential| {
                    credential.phase == api::CredentialPhase::Ready && credential.revision == 1
                })
        })
    })
    .await;
    browser.quiet().await;
    watch
}

#[tokio::test]
async fn lost_page_rebinding_joins_the_entire_profile_before_committing_and_recapturing() {
    for (lost_state, lost_reason, tab_id, page_url) in [
        (
            "page_not_found",
            "page_closed",
            9,
            "https://flat.example/en/works/9",
        ),
        (
            "page_changed",
            "page_changed",
            8,
            "https://flat.example/en/works/8",
        ),
    ] {
        let fixture = fixture().await;
        let flat = fixture.bind(FLAT, 8).await;
        let alpha = fixture.bind("trove.alpha", 7).await;
        let before = fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap();
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        let first = browser.watch().await;
        for _ in 0..2 {
            let capture = browser.next().await;
            browser.credentials(&capture, "before-rebind").await;
        }
        saved(&session, 1, 2).await;
        browser.quiet().await;
        let credentials = [
            fixture.credential(&flat).await,
            fixture.credential(&alpha).await,
        ];

        // First invalidate only flat-api. Native permits one pending operation:
        // a sibling dirty event during discovery must not queue a capture.
        let changed = |capture_sibling| {
            let bindings: Vec<_> = first["bindings"]
                .as_array()
                .unwrap()
                .iter()
                .map(|binding| {
                    let lost = binding["binding_id"] == flat.binding.binding_id;
                    json!({
                        "binding_id":binding["binding_id"],
                        "generation":if lost || capture_sibling { 2 } else { 1 },
                        "state":if lost { lost_state } else { "dirty" },
                        "reason":if lost { lost_reason } else if capture_sibling {
                            "cookie_changed"
                        } else { "subscribed" },
                    })
                })
                .collect();
            json!({"version":1,"type":"credential_watch","snapshot":{
                "request_id":first["request_id"],
                "sequence":if capture_sibling { 3 } else { 2 },
                "bindings":bindings,
            }})
        };
        // No Owner wake follows this invalidation. Publication must schedule
        // discovery whenever it consumes a lost-page snapshot, including reload.
        browser.send(changed(false)).await;
        let request = discovery(&mut browser).await;
        browser.send(changed(true)).await;
        state(&session, |snapshot| {
            snapshot.bindings.iter().any(|status| {
                status.binding == alpha
                    && matches!(
                        status.collection,
                        Collection::Rejected {
                            code: CredentialRefreshCode::Unavailable
                        }
                    )
            })
        })
        .await;
        browser.quiet().await;
        browser
            .send(json!({
                "version":1,"type":"result","request_id":request["request_id"],
                "result":{"type":"credential_tabs","tabs":[
                    {"tab_id":10,"page_url":FLAT_PAGE,"selected":false},
                    {"tab_id":tab_id,"page_url":page_url,"selected":true},
                ]},
            }))
            .await;

        let cancel = browser.next().await;
        assert_eq!(cancel["type"], "cancel");
        assert_eq!(cancel["request_id"], first["request_id"]);
        // The original listener's terminal is required before a binding commit
        // or new subscription. In-flight capture drain has its direct close test.
        browser.quiet().await;
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            before
        );
        assert_eq!(fixture.credential(&flat).await, credentials[0]);
        assert_eq!(fixture.credential(&alpha).await, credentials[1]);
        browser.cancelled(&cancel).await;

        let second = browser.watch().await;
        assert_ne!(second["request_id"], first["request_id"]);
        let mut expected_watch = first["bindings"].clone();
        for binding in expected_watch.as_array_mut().unwrap() {
            if binding["binding_id"] == flat.binding.binding_id {
                binding["tab_id"] = json!(tab_id);
                binding["page_url"] = json!(page_url);
            }
        }
        assert_eq!(second["bindings"], expected_watch);
        let rebound = BrowserWatchBindingRecord {
            binding: BrowserWatchBinding {
                tab_id,
                page_url: page_url.into(),
                ..flat.binding.clone()
            },
            revision: flat.revision + 1,
        };
        let mut after = before;
        *after.iter_mut().find(|binding| **binding == flat).unwrap() = rebound.clone();
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            after
        );
        assert_eq!(fixture.credential(&flat).await, credentials[0]);
        assert_eq!(fixture.credential(&alpha).await, credentials[1]);
        for sequence in [1, 2] {
            if sequence == 2 {
                browser
                    .change(&second, sequence, "dirty", "cookie_changed")
                    .await;
            }
            let mut accounts = std::collections::BTreeSet::new();
            for _ in 0..2 {
                let capture = browser.next().await;
                assert_eq!(capture["type"], "credentials");
                let account_id = capture["target"]["account_id"].as_str().unwrap();
                assert!(accounts.insert(account_id.to_owned()));
                let expected = if account_id == flat.binding.account_id {
                    &rebound
                } else {
                    &alpha
                };
                assert_eq!(account_id, expected.binding.account_id);
                assert_eq!(capture["tab_id"], expected.binding.tab_id);
                assert_eq!(capture["page_url"], expected.binding.page_url);
                assert_eq!(
                    capture["target"]["credential_revision"],
                    sequence.to_string()
                );
                browser.credentials(&capture, "after-rebind").await;
            }
            assert_eq!(accounts.len(), 2);
            saved(&session, 2, 2).await;
            browser.quiet().await;
        }
        assert!(
            fixture.payload(&rebound).await["cookie"]
                .as_str()
                .unwrap()
                .contains("uid_sig=fixture-after-rebind")
        );
        browser.stop_session(&session, &second).await;
        assert!(session.snapshot().failure.is_none());
        browser.close().await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}

#[tokio::test]
async fn lost_page_discovery_with_no_unique_permitted_tab_preserves_binding_and_credentials() {
    for count in [Some(0), Some(2), None] {
        let fixture = fixture().await;
        let flat = fixture.bind(FLAT, 8).await;
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        let watch = browser.watch().await;
        let capture = browser.next().await;
        browser.credentials(&capture, "before-discovery").await;
        saved(&session, 1, 1).await;
        browser.quiet().await;
        let credential = fixture.credential(&flat).await;
        let payload = fixture.payload(&flat).await;
        browser
            .change(&watch, 2, "page_not_found", "page_closed")
            .await;
        let request = discovery(&mut browser).await;
        if let Some(count) = count {
            tabs(
                &mut browser,
                &request,
                &[(9, FLAT_PAGE), (10, "https://flat.example/en/works/10")][..count],
            )
            .await;
        } else {
            browser
                .send(json!({
                    "version":1,"type":"result","request_id":request["request_id"],
                    "result":{"type":"error","code":"permission_required"},
                }))
                .await;
        }
        let expected = match count {
            Some(0) => api::BrowserEnrollmentState::NoMatchingPage,
            Some(_) => api::BrowserEnrollmentState::AmbiguousPages,
            None => api::BrowserEnrollmentState::Rejected,
        };
        state(&session, |snapshot| {
            matches!(snapshot.bindings[0].collection, Collection::PageNotFound)
                && fixture
                    .management
                    .browser_watch_live_status()
                    .last_enrollment
                    .as_option()
                    .is_some_and(|last| {
                        last.account_id == flat.binding.account_id
                            && last.provider == FLAT
                            && last.state == expected
                            && last.matching_tab_count == count.map(|count| count as u32)
                    })
        })
        .await;
        // Owner wakes must not turn the original 30-second retry into a busy loop.
        fixture.owner.notify_storage_changed().await.unwrap();
        browser.quiet().await;
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            vec![flat.clone()]
        );
        assert_eq!(fixture.credential(&flat).await, credential);
        assert_eq!(fixture.payload(&flat).await, payload);
        assert!(matches!(
            session.snapshot().bindings[0].collection,
            Collection::PageNotFound
        ));
        browser.stop_session(&session, &watch).await;
        assert!(session.snapshot().failure.is_none());
        browser.close().await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}

#[tokio::test]
async fn unique_flat_tab_enrolls_then_saves_deduplicates_and_reopens_the_same_watch() {
    let fixture = fixture().await;
    let alpha = fixture.bind("trove.alpha", 7).await;
    let account = add_account(&fixture).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let request = discovery(&mut browser).await;
    let discovering = last_enrollment(&fixture, &account);
    assert_eq!(discovering.state, api::BrowserEnrollmentState::Discovering);
    assert_eq!(discovering.matching_tab_count, None);
    assert_eq!(discovering.collection_error, None);
    assert_eq!(discovering.native_error, None);
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        vec![alpha.clone()]
    );
    missing(&fixture, &account).await;
    tabs(&mut browser, &request, &[(8, FLAT_PAGE)]).await;

    let watch = browser.watch().await;
    assert_eq!(watch["bindings"].as_array().unwrap().len(), 2);
    let enrolled = last_enrollment(&fixture, &account);
    assert_eq!(enrolled.state, api::BrowserEnrollmentState::Enrolled);
    assert_eq!(enrolled.matching_tab_count, Some(1));
    assert_eq!(enrolled.collection_error, None);
    assert_eq!(enrolled.native_error, None);
    let bindings = fixture
        .management
        .store
        .list_browser_watch_bindings()
        .await
        .unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(bindings.contains(&alpha));
    let flat = bindings
        .iter()
        .find(|binding| binding.binding.account_id == account.id)
        .unwrap()
        .clone();
    assert_eq!(flat.revision, 1);
    assert_eq!(flat.binding.browser_id, PROFILE);
    assert_eq!(flat.binding.extension_origin, ORIGIN);
    assert_eq!(flat.binding.tab_id, 8);
    assert_eq!(flat.binding.page_url, FLAT_PAGE);
    assert!(flat.binding.enabled);
    missing(&fixture, &account).await;

    for sequence in [1, 2] {
        if sequence == 2 {
            browser
                .change(&watch, sequence, "dirty", "cookie_changed")
                .await;
        }
        let mut accounts = std::collections::BTreeSet::new();
        for _ in 0..2 {
            let capture = browser.next().await;
            assert_eq!(capture["type"], "credentials");
            let account_id = capture["target"]["account_id"].as_str().unwrap();
            assert!(accounts.insert(account_id.to_owned()));
            let expected = if account_id == account.id {
                &flat
            } else {
                &alpha
            };
            assert_eq!(account_id, expected.binding.account_id);
            assert_eq!(capture["tab_id"], expected.binding.tab_id);
            assert_eq!(capture["page_url"], expected.binding.page_url);
            assert_eq!(
                capture["target"]["credential_revision"],
                (sequence - 1).to_string()
            );
            browser.credentials(&capture, "enrolled").await;
        }
        assert_eq!(
            accounts,
            std::collections::BTreeSet::from([
                alpha.binding.account_id.clone(),
                account.id.clone()
            ])
        );
        saved(&session, 1, 2).await;
        browser.quiet().await;
    }
    for binding in [&alpha, &flat] {
        let credential = fixture.credential(binding).await;
        assert_eq!(credential.phase, api::CredentialPhase::Ready);
        assert_eq!(credential.revision, 1);
        assert_eq!(credential.sync.state, api::CredentialSyncState::LocalOnly);
    }
    assert!(
        fixture.payload(&flat).await["cookie"]
            .as_str()
            .unwrap()
            .contains("uid_sig=fixture-enrolled")
    );
    browser.stop_session(&session, &watch).await;
    browser.close().await;
    drop(session);

    let mut fixture = Fixture::open_at(fixture.finish().await).await;
    register_flat(&mut fixture).await;
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        bindings
    );
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    // A persisted binding is not rediscovered, including after a full service reopen.
    let watch = browser.watch().await;
    assert_eq!(watch["bindings"].as_array().unwrap().len(), 2);
    for _ in 0..2 {
        let capture = browser.next().await;
        assert_eq!(capture["target"]["credential_revision"], "1");
        browser.credentials(&capture, "enrolled").await;
    }
    saved(&session, 1, 2).await;
    browser.quiet().await;
    assert_eq!(fixture.credential(&flat).await.revision, 1);
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        bindings
    );
    browser.stop_session(&session, &watch).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn the_selected_last_of_sixty_tabs_enrolls_and_saves_the_exact_page() {
    let fixture = fixture().await;
    let alpha = fixture.bind("trove.alpha", 7).await;
    let account = add_account(&fixture).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let request = discovery(&mut browser).await;
    let candidates: Vec<_> = (8..68)
        .map(|tab_id| {
            json!({
                "tab_id":tab_id,
                "page_url":format!("https://flat.example/en/works/{tab_id}"),
                "selected":tab_id == 67,
            })
        })
        .collect();
    browser
        .send(json!({
            "version":1,"type":"result","request_id":request["request_id"],
            "result":{"type":"credential_tabs","tabs":candidates},
        }))
        .await;

    let watch = browser.watch().await;
    assert_eq!(watch["bindings"].as_array().unwrap().len(), 2);
    let enrolled = last_enrollment(&fixture, &account);
    assert_eq!(enrolled.state, api::BrowserEnrollmentState::Enrolled);
    assert_eq!(enrolled.matching_tab_count, Some(60));
    assert_eq!(enrolled.collection_error, None);
    assert_eq!(enrolled.native_error, None);
    let bindings = fixture
        .management
        .store
        .list_browser_watch_bindings()
        .await
        .unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(bindings.contains(&alpha));
    let flat = bindings
        .iter()
        .find(|binding| binding.binding.account_id == account.id)
        .unwrap();
    assert_eq!(flat.revision, 1);
    assert_eq!(flat.binding.browser_id, PROFILE);
    assert_eq!(flat.binding.extension_origin, ORIGIN);
    assert_eq!(flat.binding.tab_id, 67);
    assert_eq!(flat.binding.page_url, "https://flat.example/en/works/67");
    assert!(flat.binding.enabled);
    missing(&fixture, &account).await;

    let mut accounts = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let capture = browser.next().await;
        assert_eq!(capture["type"], "credentials");
        let account_id = capture["target"]["account_id"].as_str().unwrap();
        assert!(accounts.insert(account_id.to_owned()));
        let expected = if account_id == account.id {
            flat
        } else {
            &alpha
        };
        assert_eq!(account_id, expected.binding.account_id);
        assert_eq!(capture["tab_id"], expected.binding.tab_id);
        assert_eq!(capture["page_url"], expected.binding.page_url);
        assert_eq!(capture["target"]["credential_revision"], "0");
        browser.credentials(&capture, "selected").await;
    }
    assert_eq!(
        accounts,
        std::collections::BTreeSet::from([alpha.binding.account_id.clone(), account.id.clone()])
    );
    saved(&session, 1, 2).await;
    browser.quiet().await;
    for binding in [&alpha, flat] {
        let credential = fixture.credential(binding).await;
        assert_eq!(credential.phase, api::CredentialPhase::Ready);
        assert_eq!(credential.revision, 1);
        assert_eq!(credential.sync.state, api::CredentialSyncState::LocalOnly);
    }
    assert!(
        fixture.payload(flat).await["cookie"]
            .as_str()
            .unwrap()
            .contains("uid_sig=fixture-selected")
    );
    browser.stop_session(&session, &watch).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn discovery_rechecks_accounts_and_the_enabled_anchor_before_persisting() {
    for disable_anchor in [false, true] {
        let fixture = fixture().await;
        let mut alpha = fixture.bind("trove.alpha", 7).await;
        let account = add_account(&fixture).await;
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        let request = discovery(&mut browser).await;
        let second_account = if disable_anchor {
            let mut disabled = alpha.binding.clone();
            disabled.enabled = false;
            alpha = fixture
                .management
                .put_browser_watch_binding(disabled, alpha.revision)
                .await
                .unwrap();
            None
        } else {
            Some(add_account(&fixture).await)
        };
        tabs(&mut browser, &request, &[(8, FLAT_PAGE)]).await;
        if disable_anchor {
            state(&session, |snapshot| {
                snapshot.bindings.len() == 1
                    && snapshot.bindings[0].binding == alpha
                    && matches!(snapshot.bindings[0].collection, Collection::Disabled)
            })
            .await;
            browser.quiet().await;
            tokio::time::timeout(WAIT, session.close())
                .await
                .unwrap()
                .unwrap();
        } else {
            let watch = saved_alpha_watch(&mut browser, &session, &alpha).await;
            browser.stop_session(&session, &watch).await;
        }
        let rejected = last_enrollment(&fixture, &account);
        assert_eq!(rejected.state, api::BrowserEnrollmentState::Rejected);
        assert_eq!(rejected.matching_tab_count, Some(1));
        assert_eq!(
            rejected.collection_error,
            Some(api::BrowserCollectionError::Conflict.into())
        );
        assert_eq!(rejected.native_error, None);
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            vec![alpha]
        );
        missing(&fixture, &account).await;
        if let Some(second_account) = second_account {
            missing(&fixture, &second_account).await;
        }
        browser.close().await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}

#[tokio::test]
async fn account_capacity_growth_during_discovery_preserves_the_existing_watch() {
    async fn add_disabled_account(fixture: &Fixture) {
        fixture
            .management
            .store
            .mutate(api::Mutation {
                command_id: id(),
                record: Some(api::Record {
                    value: Some(api::record::Value::Account(
                        api::Account {
                            id: id(),
                            provider: "trove.gamma".into(),
                            remote_id: id(),
                            label: "Disabled capacity fixture account".into(),
                            enabled: false,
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
    }

    async fn account_count(fixture: &Fixture) -> usize {
        let mut after = String::new();
        let mut count = 0;
        loop {
            let page = fixture
                .management
                .store
                .list(api::Page {
                    kind: "account".into(),
                    after,
                    limit: 128,
                    ..Default::default()
                })
                .await
                .unwrap();
            count += page.records.len();
            if page.next.is_empty() {
                return count;
            }
            after = page.next;
        }
    }

    let fixture = fixture().await;
    let alpha = fixture.bind("trove.alpha", 7).await;
    let account = add_account(&fixture).await;
    for _ in 0..126 {
        add_disabled_account(&fixture).await;
    }
    assert_eq!(account_count(&fixture).await, 128);
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let request = discovery(&mut browser).await;

    // Bindings stay unchanged, so the commit recheck reaches the Account limit
    // instead of rejecting an earlier binding-snapshot mismatch.
    add_disabled_account(&fixture).await;
    assert_eq!(account_count(&fixture).await, 129);
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        vec![alpha.clone()]
    );
    tabs(&mut browser, &request, &[(8, FLAT_PAGE)]).await;
    let watch = saved_alpha_watch(&mut browser, &session, &alpha).await;
    let rejected = last_enrollment(&fixture, &account);
    assert_eq!(rejected.state, api::BrowserEnrollmentState::Rejected);
    assert_eq!(rejected.matching_tab_count, Some(1));
    assert_eq!(
        rejected.collection_error,
        Some(api::BrowserCollectionError::ResourceExhausted.into())
    );
    assert_eq!(rejected.native_error, None);
    missing(&fixture, &account).await;
    assert_eq!(
        fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap(),
        vec![alpha.clone()]
    );
    let credential = fixture.credential(&alpha).await;
    assert_eq!(credential.phase, api::CredentialPhase::Ready);
    assert_eq!(credential.revision, 1);
    assert!(!session.snapshot().closed);
    browser.stop_session(&session, &watch).await;
    assert!(session.snapshot().failure.is_none());
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

#[tokio::test]
async fn permission_missing_or_ambiguous_tabs_leave_the_existing_watch_usable() {
    for (count, native_error) in [
        (None, "permission_required"),
        (None, "busy"),
        (Some(0), ""),
        (Some(2), ""),
    ] {
        let fixture = fixture().await;
        let alpha = fixture.bind("trove.alpha", 7).await;
        let account = add_account(&fixture).await;
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        let request = discovery(&mut browser).await;
        if let Some(count) = count {
            tabs(
                &mut browser,
                &request,
                &[(8, FLAT_PAGE), (9, "https://flat.example/en/works/123")][..count],
            )
            .await;
        } else {
            browser
                .send(json!({
                    "version":1,"type":"result","request_id":request["request_id"],
                    "result":{"type":"error","code":native_error},
                }))
                .await;
        }
        let watch = saved_alpha_watch(&mut browser, &session, &alpha).await;
        let last = last_enrollment(&fixture, &account);
        assert_eq!(last.matching_tab_count, count.map(|count| count as u32));
        assert_eq!(
            last.state,
            match count {
                Some(0) => api::BrowserEnrollmentState::NoMatchingPage,
                Some(_) => api::BrowserEnrollmentState::AmbiguousPages,
                None => api::BrowserEnrollmentState::Rejected,
            }
        );
        assert_eq!(
            last.native_error.as_deref(),
            count.is_none().then_some(native_error)
        );
        assert_eq!(
            last.collection_error,
            count.is_none().then(|| {
                if native_error == "permission_required" {
                    api::BrowserCollectionError::PermissionDenied.into()
                } else {
                    api::BrowserCollectionError::Unavailable.into()
                }
            })
        );
        missing(&fixture, &account).await;
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            vec![alpha]
        );
        browser.stop_session(&session, &watch).await;
        browser.close().await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}

#[tokio::test]
async fn no_selection_or_multiple_selections_preserve_the_existing_watch() {
    for multiple_selected in [false, true] {
        let fixture = fixture().await;
        let alpha = fixture.bind("trove.alpha", 7).await;
        let account = add_account(&fixture).await;
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        let request = discovery(&mut browser).await;
        let candidates: Vec<_> = (8..68)
            .map(|tab_id| {
                json!({
                    "tab_id":tab_id,
                    "page_url":format!("https://flat.example/en/works/{tab_id}"),
                    "selected":multiple_selected && matches!(tab_id, 66 | 67),
                })
            })
            .collect();
        browser
            .send(json!({
                "version":1,"type":"result","request_id":request["request_id"],
                "result":{"type":"credential_tabs","tabs":candidates},
            }))
            .await;

        let watch = saved_alpha_watch(&mut browser, &session, &alpha).await;
        let rejected = last_enrollment(&fixture, &account);
        if multiple_selected {
            assert_eq!(rejected.state, api::BrowserEnrollmentState::Rejected);
            assert_eq!(rejected.matching_tab_count, None);
            assert_eq!(rejected.native_error.as_deref(), Some("protocol"));
        } else {
            assert_eq!(rejected.state, api::BrowserEnrollmentState::AmbiguousPages);
            assert_eq!(rejected.matching_tab_count, Some(60));
            assert_eq!(rejected.collection_error, None);
            assert_eq!(rejected.native_error, None);
        }
        missing(&fixture, &account).await;
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            vec![alpha.clone()]
        );
        let credential = fixture.credential(&alpha).await;
        assert_eq!(credential.phase, api::CredentialPhase::Ready);
        assert_eq!(credential.revision, 1);
        assert!(!session.snapshot().closed);
        browser.stop_session(&session, &watch).await;
        assert!(session.snapshot().failure.is_none());
        browser.close().await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}

#[tokio::test]
async fn cancelled_discovery_waits_for_its_original_terminal_or_eof_without_binding() {
    for disconnect in [false, true] {
        let fixture = fixture().await;
        let alpha = fixture.bind("trove.alpha", 7).await;
        let account = add_account(&fixture).await;
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        let request = discovery(&mut browser).await;
        session.begin_close();
        let cancel = browser.next().await;
        assert_eq!(cancel["type"], "cancel");
        assert_eq!(cancel["request_id"], request["request_id"]);
        browser.quiet().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(30), session.wait_stopped())
                .await
                .is_err()
        );
        assert!(!session.snapshot().closed);
        if disconnect {
            browser.disconnect().await;
        } else {
            browser.cancelled(&cancel).await;
            tokio::time::timeout(WAIT, session.close())
                .await
                .unwrap()
                .unwrap();
            browser.close().await;
        }
        tokio::time::timeout(WAIT, session.close())
            .await
            .unwrap()
            .unwrap();
        assert!(session.snapshot().closed);
        assert!(session.snapshot().failure.is_none());
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            vec![alpha]
        );
        missing(&fixture, &account).await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}

#[tokio::test]
async fn enrollment_requires_one_enabled_profile_and_one_unbound_account_per_provider() {
    #[derive(Clone, Copy)]
    enum Ineligible {
        NoProfile,
        DisabledProfile,
        MultipleProfiles,
        DisabledBinding,
        DisabledBindingElsewhere,
        MultipleAccounts,
    }
    for reason in [
        Ineligible::NoProfile,
        Ineligible::DisabledProfile,
        Ineligible::MultipleProfiles,
        Ineligible::DisabledBinding,
        Ineligible::DisabledBindingElsewhere,
        Ineligible::MultipleAccounts,
    ] {
        let fixture = fixture().await;
        let account = add_account(&fixture).await;
        let alpha = if matches!(reason, Ineligible::NoProfile) {
            None
        } else {
            Some(fixture.bind("trove.alpha", 7).await)
        };
        match reason {
            Ineligible::NoProfile => {}
            Ineligible::DisabledProfile => {
                let alpha = alpha.as_ref().unwrap();
                let mut disabled = alpha.binding.clone();
                disabled.enabled = false;
                fixture
                    .management
                    .put_browser_watch_binding(disabled, alpha.revision)
                    .await
                    .unwrap();
            }
            Ineligible::MultipleProfiles => {
                let other = fixture.bind("trove.gamma", 9).await;
                let mut binding = other.binding;
                binding.browser_id = id();
                fixture
                    .management
                    .put_browser_watch_binding(binding, other.revision)
                    .await
                    .unwrap();
            }
            Ineligible::DisabledBinding | Ineligible::DisabledBindingElsewhere => {
                fixture
                    .management
                    .put_browser_watch_binding(
                        BrowserWatchBinding {
                            binding_id: id(),
                            account_id: account.id.clone(),
                            browser_id: if matches!(reason, Ineligible::DisabledBindingElsewhere) {
                                id()
                            } else {
                                PROFILE.into()
                            },
                            tab_id: 8,
                            page_url: FLAT_PAGE.into(),
                            extension_origin: ORIGIN.into(),
                            enabled: false,
                        },
                        0,
                    )
                    .await
                    .unwrap();
            }
            Ineligible::MultipleAccounts => {
                add_account(&fixture).await;
            }
        }
        let before = fixture
            .management
            .store
            .list_browser_watch_bindings()
            .await
            .unwrap();
        let mut browser = Browser::open(fixture.native()).await;
        let session = fixture.start();
        if matches!(reason, Ineligible::NoProfile | Ineligible::DisabledProfile) {
            browser.quiet().await;
            tokio::time::timeout(WAIT, session.close())
                .await
                .unwrap()
                .unwrap();
        } else {
            let watch = saved_alpha_watch(&mut browser, &session, alpha.as_ref().unwrap()).await;
            browser.stop_session(&session, &watch).await;
        }
        assert_eq!(
            fixture
                .management
                .store
                .list_browser_watch_bindings()
                .await
                .unwrap(),
            before
        );
        missing(&fixture, &account).await;
        browser.close().await;
        drop(session);
        fixture.finish().await.close().unwrap();
    }
}
