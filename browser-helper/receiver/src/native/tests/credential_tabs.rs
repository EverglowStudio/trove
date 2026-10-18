//! The inventory shares the existing real native pipes, UDS and operation owner.
use super::*;
use crate::native::{CredentialTab, CredentialWatchBinding, MAX_TABS};

const CREDENTIAL_PAGE: &str = "https://creator.beta.example/posts/123";

fn request() -> Request {
    let declaration = credential_declaration("trove.beta");
    Request::CredentialTabs {
        version: 1,
        request_id: Uuid::new_v4().to_string(),
        rule_ref: declaration.rule_ref("synthetic-artifact").unwrap(),
        collection: Box::new(declaration.collection),
        expires_at_ms: wire::now().unwrap() + 60_000,
    }
}

fn candidate(tab_id: u64) -> CredentialTab {
    CredentialTab {
        tab_id,
        page_url: CREDENTIAL_PAGE.into(),
        selected: false,
    }
}

fn reply(request: &Request, tabs: Vec<CredentialTab>) -> Reply {
    Reply {
        version: 1,
        kind: ReplyKind::Result,
        request_id: request.id().into(),
        result: Outcome::CredentialTabs { tabs },
    }
}

fn start_client(
    config: Config,
    browser_id: &'static str,
    request: Request,
    stop: CancellationToken,
) -> JoinHandle<Result<Vec<CredentialTab>, Error>> {
    let Request::CredentialTabs {
        rule_ref,
        collection,
        expires_at_ms,
        ..
    } = request
    else {
        unreachable!()
    };
    tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .credential_tabs(browser_id, rule_ref, *collection, expires_at_ms, &stop)
            .await
    })
}

async fn finish(
    operation: JoinHandle<Result<Vec<CredentialTab>, Error>>,
) -> Result<Vec<CredentialTab>, Error> {
    tokio::time::timeout(WAIT, operation)
        .await
        .unwrap()
        .unwrap()
}

#[test]
fn credential_tabs_wire_validates_rules_deadlines_and_control_budget() {
    let request = request();
    let now = wire::now().unwrap();
    request.validate(now).unwrap();
    assert_eq!(request.reply_limit(), MAX_CONTROL_BYTES);
    assert_eq!(probe().reply_limit(), MAX_FRAME_BYTES);
    let encoded = serde_json::to_value(&request).unwrap();
    assert_eq!(encoded["type"], "credential_tabs");
    for (field, value) in [
        ("version", json!(2)),
        ("request_id", json!("invalid")),
        ("rule_ref", json!({})),
        ("collection", json!({})),
        ("page_url", json!(CREDENTIAL_PAGE)),
    ] {
        let mut invalid = encoded.clone();
        invalid[field] = value;
        assert!(
            serde_json::from_value::<Request>(invalid)
                .map(|value| value.validate(now).is_err())
                .unwrap_or(true),
            "{field}"
        );
    }
    for (field, value) in [
        ("declaration_digest", json!("A".repeat(64))),
        ("provider", json!("bad provider")),
    ] {
        let mut invalid = encoded.clone();
        invalid["rule_ref"][field] = value;
        assert_eq!(
            serde_json::from_value::<Request>(invalid)
                .unwrap()
                .validate(now),
            Err(Error::InvalidRequest)
        );
    }
    let mut invalid = encoded.clone();
    invalid["collection"]["page_scopes"][0]["origin"] = json!("http://beta.example");
    assert_eq!(
        serde_json::from_value::<Request>(invalid)
            .unwrap()
            .validate(now),
        Err(Error::InvalidRequest)
    );
    for expiry in [
        now,
        now - 1,
        now + trove_browser_contract::MAX_LIFETIME_MS + 1,
        wire::JS_MAX + 1,
    ] {
        let mut invalid = encoded.clone();
        invalid["expires_at_ms"] = json!(expiry);
        assert_eq!(
            serde_json::from_value::<Request>(invalid)
                .unwrap()
                .validate(now),
            Err(Error::Expired)
        );
    }
    let mut oversized = encoded;
    oversized["rule_ref"]["artifact"] = json!("x".repeat(MAX_CONTROL_BYTES));
    assert_eq!(
        serde_json::from_value::<Request>(oversized)
            .unwrap()
            .validate(now),
        Err(Error::ResourceExhausted)
    );
}

#[test]
fn credential_tabs_wire_requires_exact_canonical_authorized_metadata() {
    let request = request();
    let now = wire::now().unwrap();
    for tabs in [vec![], vec![candidate(7)], vec![candidate(7), candidate(8)]] {
        reply(&request, tabs).validate(&request, now).unwrap();
    }
    for page_url in [
        "http://creator.beta.example/",
        "https://other.test/",
        "https://beta.example.evil.test/",
        "https://creator.beta.example:8443/",
        "https://creator.beta.example:443/",
        "https://creator.beta.example/#fragment",
        "https://creator.beta.example/#",
        "https://CREATOR.beta.example/",
        "https://creator.beta.example",
        "https://user@creator.beta.example/",
        "https://creator.beta.example/a/../b",
        "https://bad_host.beta.example/",
        "https://creator.beta.example./",
    ] {
        assert_eq!(
            reply(
                &request,
                vec![CredentialTab {
                    tab_id: 7,
                    page_url: page_url.into(),
                    selected: false,
                }]
            )
            .validate(&request, now),
            Err(Error::Protocol),
            "{page_url}"
        );
    }
    for tabs in [
        vec![candidate(wire::JS_MAX + 1)],
        vec![candidate(7), candidate(7)],
        (0..=MAX_TABS as u64).map(candidate).collect(),
    ] {
        assert_eq!(
            reply(&request, tabs).validate(&request, now),
            Err(Error::Protocol)
        );
    }
    let mut wrong = reply(&request, vec![candidate(7)]);
    wrong.version = 2;
    assert_eq!(wrong.validate(&request, now), Err(Error::Protocol));
    wrong.version = 1;
    wrong.request_id = Uuid::new_v4().to_string();
    assert_eq!(wrong.validate(&request, now), Err(Error::Protocol));
    assert_eq!(
        reply(&request, vec![]).validate(&probe(), now),
        Err(Error::Protocol)
    );
    assert_eq!(
        tabs(&request, &[]).validate(&request, now),
        Err(Error::Protocol)
    );
    assert_eq!(
        reply(&request, vec![]).validate(&request, request.expiry().unwrap()),
        Err(Error::Expired)
    );
    Reply::error(request.id(), Error::Cancelled)
        .validate(&request, request.expiry().unwrap())
        .unwrap();
    let value = serde_json::to_value(candidate(7)).unwrap();
    assert_eq!(
        value,
        json!({"tab_id":7,"page_url":CREDENTIAL_PAGE,"selected":false})
    );
    assert_eq!(
        serde_json::from_value::<CredentialTab>(value.clone()).unwrap(),
        candidate(7)
    );
    let mut unknown = value;
    unknown["window_id"] = json!(1);
    assert!(serde_json::from_value::<CredentialTab>(unknown).is_err());
    let mut unknown = serde_json::to_value(reply(&request, vec![])).unwrap();
    unknown["result"]["cookie"] = json!("not permitted");
    assert!(serde_json::from_value::<Reply>(unknown).is_err());
}

#[test]
fn credential_tabs_wire_requires_a_selected_boolean() {
    let request = request();
    let encoded = serde_json::to_value(reply(&request, vec![candidate(7)])).unwrap();
    for selected in [false, true] {
        let mut value = encoded.clone();
        value["result"]["tabs"][0]["selected"] = json!(selected);
        let response = serde_json::from_value::<Reply>(value.clone()).unwrap();
        response.validate(&request, wire::now().unwrap()).unwrap();
        assert_eq!(serde_json::to_value(response).unwrap(), value);
    }
    let mut missing = encoded.clone();
    missing["result"]["tabs"][0]
        .as_object_mut()
        .unwrap()
        .remove("selected");
    assert!(serde_json::from_value::<Reply>(missing).is_err());
    for selected in [json!(null), json!(0), json!("false")] {
        let mut invalid = encoded.clone();
        invalid["result"]["tabs"][0]["selected"] = selected;
        assert!(serde_json::from_value::<Reply>(invalid).is_err());
    }
}

#[test]
fn credential_tabs_wire_bounds_the_complete_response_envelope_at_32_kib() {
    let request = request();
    let now = wire::now().unwrap();
    let mut response = reply(
        &request,
        (0..3)
            .map(|tab_id| CredentialTab {
                tab_id,
                page_url: format!("https://creator.beta.example/{}", "x".repeat(10_000)),
                selected: false,
            })
            .collect(),
    );
    let remaining = MAX_CONTROL_BYTES - serde_json::to_vec(&response).unwrap().len();
    let Outcome::CredentialTabs { tabs } = &mut response.result else {
        unreachable!()
    };
    tabs[2].page_url.push_str(&"x".repeat(remaining));
    assert_eq!(
        serde_json::to_vec(&response).unwrap().len(),
        MAX_CONTROL_BYTES
    );
    response.validate(&request, now).unwrap();
    let Outcome::CredentialTabs { tabs } = &mut response.result else {
        unreachable!()
    };
    tabs[2].page_url.push('x');
    assert_eq!(response.validate(&request, now), Err(Error::Protocol));
}

#[tokio::test]
async fn credential_tabs_uses_only_the_explicit_profile_and_preserves_empty_or_ambiguous_results() {
    let dir = Directory::new();
    let config = dir.config();
    let first = Browser::start(config.clone(), PROFILE1).await;
    let mut selected = Browser::start(config.clone(), PROFILE2).await;
    for candidates in [vec![], vec![candidate(7)], vec![candidate(7), candidate(8)]] {
        let original = request();
        let operation = start_client(
            config.clone(),
            PROFILE2,
            original.clone(),
            CancellationToken::new(),
        );
        let received = selected.next().await;
        let mut expected = serde_json::to_value(original).unwrap();
        expected["request_id"] = json!(received.id());
        assert_eq!(serde_json::to_value(&received).unwrap(), expected);
        selected.reply(reply(&received, candidates.clone())).await;
        assert_eq!(finish(operation).await, Ok(candidates));
    }
    first.close(Ok(())).await;
    selected.close(Ok(())).await;
}

#[tokio::test]
async fn credential_tabs_preserves_all_selected_candidates_and_rejects_multiple_selections() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let mut candidates: Vec<_> = (8..68).map(candidate).collect();
    candidates[29].selected = true;
    let operation = start_client(
        config.clone(),
        PROFILE1,
        request(),
        CancellationToken::new(),
    );
    let received = browser.next().await;
    browser.reply(reply(&received, candidates.clone())).await;
    assert_eq!(finish(operation).await, Ok(candidates.clone()));

    candidates[47].selected = true;
    let operation = start_client(config, PROFILE1, request(), CancellationToken::new());
    let received = browser.next().await;
    browser.reply(reply(&received, candidates)).await;
    assert_eq!(finish(operation).await, Err(Error::Protocol));
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_tabs_returns_typed_permission_and_protocol_failures_without_partial_candidates()
{
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    for failure in [
        Error::PermissionRequired,
        Error::ResourceExhausted,
        Error::Protocol,
    ] {
        let operation = start_client(
            config.clone(),
            PROFILE1,
            request(),
            CancellationToken::new(),
        );
        let received = browser.next().await;
        let response = if failure == Error::Protocol {
            reply(&received, vec![candidate(7), candidate(7)])
        } else {
            Reply::error(received.id(), failure)
        };
        browser.reply(response).await;
        assert_eq!(finish(operation).await, Err(failure));
    }
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_tabs_cancellation_and_expiry_wait_for_the_original_terminal() {
    for expire in [false, true] {
        let dir = Directory::new();
        let config = dir.config();
        let mut browser = Browser::start(config.clone(), PROFILE1).await;
        let mut request = request();
        if expire && let Request::CredentialTabs { expires_at_ms, .. } = &mut request {
            *expires_at_ms = wire::now().unwrap() + 100;
        }
        let stop = CancellationToken::new();
        let operation = start_client(config.clone(), PROFILE1, request, stop.clone());
        let received = browser.next().await;
        if !expire {
            stop.cancel();
        }
        assert!(
            matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == received.id())
        );
        busy(&config).await;
        assert!(!operation.is_finished());
        browser
            .reply(Reply::error(received.id(), Error::Cancelled))
            .await;
        assert_eq!(
            finish(operation).await,
            Err(if expire {
                Error::Expired
            } else {
                Error::Cancelled
            })
        );
        browser.close(Ok(())).await;
    }
}

#[tokio::test]
async fn credential_tabs_observer_drop_keeps_busy_until_terminal_and_browser_eof_joins() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let operation = start_client(
        config.clone(),
        PROFILE1,
        request(),
        CancellationToken::new(),
    );
    let received = browser.next().await;
    operation.abort();
    assert!(operation.await.unwrap_err().is_cancelled());
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == received.id())
    );
    busy(&config).await;
    browser
        .reply(Reply::error(received.id(), Error::Cancelled))
        .await;
    // The same original slot remains usable after the matching terminal.
    let operation = start_client(config, PROFILE1, request(), CancellationToken::new());
    browser.next().await;
    browser.close(Err(Error::Disconnected)).await;
    assert_eq!(finish(operation).await, Err(Error::Disconnected));
}

#[tokio::test]
async fn credential_tabs_native_control_limit_includes_received_json_whitespace() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let operation = start_client(config, PROFILE1, request(), CancellationToken::new());
    let received = browser.next().await;
    let mut bytes = serde_json::to_vec(&reply(&received, vec![])).unwrap();
    bytes.resize(MAX_CONTROL_BYTES + 1, b' ');
    browser
        .input
        .write_all(&(bytes.len() as u32).to_ne_bytes())
        .await
        .unwrap();
    browser.input.write_all(&bytes).await.unwrap();
    assert_eq!(finish(operation).await, Err(Error::Protocol));
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_tabs_coexists_with_the_existing_watch_and_its_cancel_lifecycle() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let Request::CredentialTabs {
        rule_ref,
        collection,
        expires_at_ms,
        ..
    } = request()
    else {
        unreachable!()
    };
    let watch = Request::WatchCredentials {
        version: 1,
        request_id: Uuid::new_v4().to_string(),
        expires_at_ms,
        bindings: vec![CredentialWatchBinding {
            binding_id: Uuid::new_v4().to_string(),
            account_id: Uuid::new_v4().to_string(),
            tab_id: 7,
            page_url: CREDENTIAL_PAGE.into(),
            rule_ref,
            collection: *collection,
        }],
    };
    let mut events = observer(&config, PROFILE1, &watch).await;
    assert_eq!(browser.next().await.id(), watch.id());
    browser
        .reply(Reply {
            version: 1,
            kind: ReplyKind::Result,
            request_id: watch.id().into(),
            result: Outcome::Watching,
        })
        .await;
    assert!(matches!(
        response(&mut events).await.result,
        Outcome::Watching
    ));
    let operation = start_client(
        config.clone(),
        PROFILE1,
        request(),
        CancellationToken::new(),
    );
    let received = browser.next().await;
    framing::write(&mut events, &watch.cancel(), MAX_CONTROL_BYTES)
        .await
        .unwrap();
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == watch.id())
    );
    browser
        .reply(Reply::error(watch.id(), Error::Cancelled))
        .await;
    error(response(&mut events).await, Error::Cancelled);
    assert!(!operation.is_finished());
    busy(&config).await;
    browser.reply(reply(&received, vec![candidate(7)])).await;
    assert_eq!(finish(operation).await, Ok(vec![candidate(7)]));
    drop(events);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_tabs_uds_control_limit_rejects_an_oversized_prefix_without_waiting_for_body() {
    let dir = Directory::new();
    let config = dir.config();
    let mut endpoint = local::Endpoint::bind(&config, PROFILE1).unwrap();
    let operation = start_client(config, PROFILE1, request(), CancellationToken::new());
    let (mut stream, _) = tokio::time::timeout(WAIT, endpoint.listener.as_ref().unwrap().accept())
        .await
        .unwrap()
        .unwrap();
    framing::write(
        &mut stream,
        &Connected {
            version: 1,
            kind: wire::ConnectedKind::Connected,
            browser_id: PROFILE1.into(),
            extension_origin: ORIGIN.into(),
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let received: Request = framing::read(&mut stream, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(received, Request::CredentialTabs { .. }));
    stream
        .write_all(&((MAX_CONTROL_BYTES + 1) as u32).to_ne_bytes())
        .await
        .unwrap();
    assert_eq!(finish(operation).await, Err(Error::Protocol));
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(WAIT, stream.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    drop(stream);
    endpoint.close().unwrap();
}

#[tokio::test]
async fn credential_tabs_rejects_pre_cancelled_and_invalid_calls_without_connecting() {
    let dir = Directory::new();
    let stop = CancellationToken::new();
    stop.cancel();
    assert_eq!(
        finish(start_client(dir.config(), PROFILE1, request(), stop)).await,
        Err(Error::Cancelled)
    );
    assert_eq!(
        finish(start_client(
            dir.config(),
            "invalid",
            request(),
            CancellationToken::new()
        ))
        .await,
        Err(Error::InvalidRequest)
    );
    let mut expired = request();
    if let Request::CredentialTabs { expires_at_ms, .. } = &mut expired {
        *expires_at_ms = 0;
    }
    assert_eq!(
        finish(start_client(
            dir.config(),
            PROFILE1,
            expired,
            CancellationToken::new()
        ))
        .await,
        Err(Error::Expired)
    );
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
}
