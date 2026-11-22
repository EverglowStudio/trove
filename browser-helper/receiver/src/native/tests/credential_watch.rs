//! Source contracts use the existing real native pipes and UDS fixture.
use super::*;
use crate::native::{
    CredentialWatchBinding, CredentialWatchChange, CredentialWatchReason, CredentialWatchSnapshot,
    CredentialWatchState, MAX_CREDENTIAL_WATCH_BINDINGS,
    wire::{BrowserFrame, WatchFrame, WatchKind},
};
use tokio::sync::watch;

fn watch_request() -> Request {
    let Request::Credentials {
        target,
        page_url,
        tab_id,
        expires_at_ms,
        ..
    } = credential_request("trove.gamma", "https://www.gamma.example/home")
    else {
        unreachable!()
    };
    Request::WatchCredentials {
        version: 1,
        request_id: Uuid::now_v7().to_string(),
        expires_at_ms,
        bindings: vec![CredentialWatchBinding {
            binding_id: Uuid::now_v7().to_string(),
            account_id: target.account_id,
            tab_id,
            page_url,
            rule_ref: target.rule_ref,
            collection: target.collection,
        }],
    }
}

fn watch_request_with_count(count: usize) -> Request {
    let providers = [
        "alpha",
        "beta",
        "gamma",
        "flat-api",
        "multi-origin",
        "headers",
        "cookie-bound",
        "bearer",
        "identity",
        "session",
    ];
    let mut request = watch_request();
    let Request::WatchCredentials { bindings, .. } = &mut request else {
        unreachable!()
    };
    *bindings = (0..count)
        .map(|index| {
            let declaration =
                credential_declaration(&format!("trove.{}", providers[index % providers.len()]));
            CredentialWatchBinding {
                binding_id: Uuid::now_v7().to_string(),
                account_id: Uuid::now_v7().to_string(),
                tab_id: index as u64 + 1,
                page_url: format!("{}/", declaration.collection.page_scopes[0].origin),
                rule_ref: declaration.rule_ref("synthetic-artifact").unwrap(),
                collection: declaration.collection,
            }
        })
        .collect();
    request
}

fn watching(request: &Request) -> Reply {
    Reply {
        version: 1,
        kind: ReplyKind::Result,
        request_id: request.id().into(),
        result: Outcome::Watching,
    }
}

fn dirty(request: &Request, sequence: u64) -> WatchFrame {
    let Request::WatchCredentials { bindings, .. } = request else {
        unreachable!()
    };
    WatchFrame {
        version: 1,
        kind: WatchKind::CredentialWatch,
        snapshot: CredentialWatchSnapshot {
            request_id: request.id().into(),
            sequence,
            bindings: bindings
                .iter()
                .map(|binding| CredentialWatchChange {
                    binding_id: binding.binding_id.clone(),
                    generation: sequence,
                    state: CredentialWatchState::Dirty,
                    reason: if sequence == 1 {
                        CredentialWatchReason::Subscribed
                    } else {
                        CredentialWatchReason::CookieChanged
                    },
                })
                .collect(),
        },
    }
}

async fn send_dirty(browser: &mut Browser, request: &Request, sequence: u64) {
    framing::write(
        &mut browser.input,
        &dirty(request, sequence),
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
}

async fn update(stream: &mut UnixStream) -> CredentialWatchSnapshot {
    let frame: BrowserFrame = tokio::time::timeout(WAIT, framing::read(stream, MAX_CONTROL_BYTES))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let BrowserFrame::Watch(frame) = frame else {
        panic!("expected non-secret watch snapshot")
    };
    frame.snapshot
}

#[tokio::test]
async fn credential_watch_dirty_does_not_consume_or_finish_the_original_capture_slot() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let watch = watch_request();
    let mut events = observer(&config, PROFILE1, &watch).await;
    assert_eq!(browser.next().await.id(), watch.id());
    browser.reply(watching(&watch)).await;
    assert!(matches!(
        response(&mut events).await.result,
        Outcome::Watching
    ));
    send_dirty(&mut browser, &watch, 1).await;
    assert_eq!(update(&mut events).await.sequence, 1);

    let capture = capture_request();
    let mut operation = observer(&config, PROFILE1, &capture).await;
    assert_eq!(browser.next().await.id(), capture.id());
    send_dirty(&mut browser, &watch, 2).await;
    assert_eq!(update(&mut events).await.sequence, 2);
    framing::write(&mut events, &watch.cancel(), MAX_CONTROL_BYTES)
        .await
        .unwrap();
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == watch.id())
    );
    browser
        .reply(Reply::error(watch.id(), Error::Cancelled))
        .await;
    assert!(matches!(
        response(&mut events).await.result,
        Outcome::Error {
            code: Error::Cancelled
        }
    ));
    let mut busy = observer(&config, PROFILE1, &probe()).await;
    assert!(matches!(
        response(&mut busy).await.result,
        Outcome::Error { code: Error::Busy }
    ));
    browser.reply(captured(&capture)).await;
    assert!(matches!(
        response(&mut operation).await.result,
        Outcome::Capture { .. }
    ));
    drop((events, operation, busy));
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_watch_client_cancels_and_joins_listener_removal_without_replaying_a_write() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let Request::WatchCredentials {
        bindings,
        expires_at_ms,
        ..
    } = watch_request_with_count(MAX_CREDENTIAL_WATCH_BINDINGS)
    else {
        unreachable!()
    };
    let (updates, mut changed) = watch::channel(None);
    let stop = CancellationToken::new();
    let cancelled = stop.clone();
    let owner = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .watch_credentials(PROFILE1, bindings, expires_at_ms, updates, &cancelled)
            .await
    });
    let request = browser.next().await;
    browser.reply(watching(&request)).await;
    send_dirty(&mut browser, &request, 1).await;
    tokio::time::timeout(WAIT, async {
        loop {
            changed.changed().await.unwrap();
            if changed.borrow_and_update().is_some() {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        changed.borrow().as_ref().unwrap().bindings[0].state,
        CredentialWatchState::Dirty
    );
    assert_eq!(
        changed.borrow().as_ref().unwrap().bindings.len(),
        MAX_CREDENTIAL_WATCH_BINDINGS
    );
    stop.cancel();
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == request.id())
    );
    assert!(!owner.is_finished());
    // An in-flight invalidation is not a terminal or a write receipt.
    send_dirty(&mut browser, &request, 2).await;
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    assert!(matches!(
        tokio::time::timeout(WAIT, owner).await.unwrap().unwrap(),
        Err(Error::Cancelled)
    ));
    assert!(changed.borrow().is_none());
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_watch_late_setup_ack_after_cancel_still_drains_the_same_owner() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = watch_request();
    let mut events = observer(&config, PROFILE1, &request).await;
    assert_eq!(browser.next().await.id(), request.id());
    framing::write(&mut events, &request.cancel(), MAX_CONTROL_BYTES)
        .await
        .unwrap();
    assert!(matches!(browser.next().await, Request::Cancel { .. }));
    browser.reply(watching(&request)).await;
    send_dirty(&mut browser, &request, 1).await;
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == request.id())
    );
    let mut busy = observer(&config, PROFILE1, &probe()).await;
    assert!(matches!(
        response(&mut busy).await.result,
        Outcome::Error { code: Error::Busy }
    ));
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    assert!(matches!(
        response(&mut events).await.result,
        Outcome::Error {
            code: Error::Cancelled
        }
    ));
    drop((events, busy));
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_watch_observer_eof_does_not_release_subscription_before_chrome_terminal() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = watch_request();
    let mut events = observer(&config, PROFILE1, &request).await;
    browser.next().await;
    browser.reply(watching(&request)).await;
    assert!(matches!(
        response(&mut events).await.result,
        Outcome::Watching
    ));
    drop(events);
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == request.id())
    );
    let mut second = observer(&config, PROFILE1, &watch_request()).await;
    assert!(matches!(
        response(&mut second).await.result,
        Outcome::Error { code: Error::Busy }
    ));
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    drop(second);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn credential_watch_unknown_binding_or_nonmonotonic_snapshot_closes_the_owned_transport() {
    for corrupt in 0..3 {
        let dir = Directory::new();
        let config = dir.config();
        let mut browser = Browser::start(config.clone(), PROFILE1).await;
        let request = watch_request();
        let mut events = observer(&config, PROFILE1, &request).await;
        browser.next().await;
        browser.reply(watching(&request)).await;
        assert!(matches!(
            response(&mut events).await.result,
            Outcome::Watching
        ));
        send_dirty(&mut browser, &request, 1).await;
        update(&mut events).await;
        let mut frame = dirty(&request, 2);
        match corrupt {
            0 => frame.snapshot.bindings[0].binding_id = Uuid::now_v7().to_string(),
            1 => frame.snapshot.sequence = 1,
            _ => frame.snapshot.bindings[0].generation = 0,
        }
        framing::write(&mut browser.input, &frame, MAX_CONTROL_BYTES)
            .await
            .unwrap();
        browser.close(Err(Error::Protocol)).await;
        drop(events);
    }
}

#[tokio::test]
async fn credential_watch_browser_eof_is_observable_and_joins_the_real_pipe_owner() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let Request::WatchCredentials {
        bindings,
        expires_at_ms,
        ..
    } = watch_request()
    else {
        unreachable!()
    };
    let (updates, mut changed) = watch::channel(None);
    let owner = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .watch_credentials(
                PROFILE1,
                bindings,
                expires_at_ms,
                updates,
                &CancellationToken::new(),
            )
            .await
    });
    let request = browser.next().await;
    browser.reply(watching(&request)).await;
    send_dirty(&mut browser, &request, 1).await;
    tokio::time::timeout(WAIT, async {
        loop {
            changed.changed().await.unwrap();
            if changed.borrow_and_update().is_some() {
                break;
            }
        }
    })
    .await
    .unwrap();
    browser.close(Err(Error::Disconnected)).await;
    assert!(matches!(
        tokio::time::timeout(WAIT, owner).await.unwrap().unwrap(),
        Err(Error::Disconnected)
    ));
    assert!(changed.borrow().is_none());
}

#[test]
fn credential_watch_accepts_all_eleven_declarations_and_sixteen_complete_bindings() {
    assert_eq!(MAX_CREDENTIAL_WATCH_BINDINGS, 16);
    for count in [11, MAX_CREDENTIAL_WATCH_BINDINGS] {
        let request = watch_request_with_count(count);
        request.validate(wire::now().unwrap()).unwrap();
        let Request::WatchCredentials { bindings, .. } = &request else {
            unreachable!()
        };
        assert_eq!(bindings.len(), count);
        let first = dirty(&request, 1).snapshot;
        assert_eq!(first.bindings.len(), count);
        first.validate(request.id(), bindings, None).unwrap();
        let latest = dirty(&request, 2).snapshot;
        latest
            .validate(request.id(), bindings, Some(&first))
            .unwrap();
        let mut incomplete = latest;
        incomplete.bindings.pop();
        assert_eq!(
            incomplete.validate(request.id(), bindings, Some(&first)),
            Err(Error::Protocol)
        );
    }
    assert_eq!(
        watch_request_with_count(MAX_CREDENTIAL_WATCH_BINDINGS + 1).validate(wire::now().unwrap()),
        Err(Error::InvalidRequest)
    );
    let mut oversized = watch_request_with_count(MAX_CREDENTIAL_WATCH_BINDINGS);
    let Request::WatchCredentials { bindings, .. } = &mut oversized else {
        unreachable!()
    };
    for binding in bindings.iter_mut() {
        binding.page_url.push_str(&"x".repeat(2048));
    }
    crate::native::credential_watch::validate_bindings(bindings).unwrap();
    assert!(serde_json::to_vec(&oversized).unwrap().len() > MAX_CONTROL_BYTES);
    assert_eq!(
        oversized.validate(wire::now().unwrap()),
        Err(Error::ResourceExhausted)
    );
}

#[test]
fn credential_watch_wire_is_closed_bounded_and_has_no_material_or_store_field() {
    let request = watch_request();
    request.validate(wire::now().unwrap()).unwrap();
    let original = serde_json::to_value(&request).unwrap();
    for field in ["materials", "headers", "cookie_store", "script"] {
        let mut invalid = original.clone();
        invalid["bindings"][0][field] = json!("must-not-be-accepted");
        assert!(serde_json::from_value::<Request>(invalid).is_err());
    }
    let mut duplicate = request.clone();
    let Request::WatchCredentials { bindings, .. } = &mut duplicate else {
        unreachable!()
    };
    bindings.push(bindings[0].clone());
    assert_eq!(
        duplicate.validate(wire::now().unwrap()),
        Err(Error::InvalidRequest)
    );
    let mut oversized = request;
    let Request::WatchCredentials { bindings, .. } = &mut oversized else {
        unreachable!()
    };
    bindings[0].rule_ref.artifact = "x".repeat(MAX_CONTROL_BYTES);
    assert_eq!(
        oversized.validate(wire::now().unwrap()),
        Err(Error::ResourceExhausted)
    );
}
